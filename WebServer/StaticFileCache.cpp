// StaticFileCache.cpp
#include "StaticFileCache.h"
#include "config.h"

#include <chrono>
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

const size_t StaticFileCache::kMaxFileSize;
const size_t StaticFileCache::kMaxTotalBytes;
const long long StaticFileCache::kRevalidateMs;

namespace {

long long nowMs() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch())
      .count();
}

void buildHeaders(CachedFile& entry, const std::string& contentType) {
  std::string base = "HTTP/1.1 200 OK\r\nContent-Type: " + contentType +
                     "\r\nContent-Length: " + std::to_string(entry.size) +
                     "\r\nServer: LinYa's Web Server\r\n";
  entry.headerClose = base + "\r\n";
  entry.headerKeepAlive =
      base + "Connection: Keep-Alive\r\nKeep-Alive: timeout=" +
      std::to_string(kDefaultKeepAliveMs) + "\r\n\r\n";
}

// 复制一份缓存条目给线程本地缓存。CachedFile 含原子成员，不能直接拷贝，
// 这里手工复制需要的内容。这样每个线程的 shared_ptr 引用计数都在自己的
// 控制块上，不会在多个线程之间争抢同一个 cache line。
std::shared_ptr<const CachedFile> cloneEntry(const CachedFile& src) {
  auto e = std::make_shared<CachedFile>();
  e->body = src.body;
  e->size = src.size;
  e->mtimeNs = src.mtimeNs;
  e->headerClose = src.headerClose;
  e->headerKeepAlive = src.headerKeepAlive;
  return e;
}

// 线程本地一级缓存：保存该线程最近一次命中的文件条目
struct ThreadLocalEntry {
  std::string path;
  std::shared_ptr<const CachedFile> file;
  long long lastCheckMs = 0;
  unsigned long long generation = 0;
};

thread_local ThreadLocalEntry tlEntry;

}  // namespace

StaticFileCache& StaticFileCache::instance() {
  // C++11 保证局部静态变量的初始化是线程安全的
  static StaticFileCache inst;
  return inst;
}

StaticFileCache::StaticFileCache() : totalBytes_(0) {
  pthread_rwlock_init(&rwlock_, nullptr);
}

StaticFileCache::~StaticFileCache() {
  pthread_rwlock_destroy(&rwlock_);
}

bool StaticFileCache::isSafePath(const std::string& path) {
  if (path.empty()) return false;
  if (path[0] == '/') return false;                              // 绝对路径
  if (path.find("..") != std::string::npos) return false;        // 目录穿越
  if (path.find('\\') != std::string::npos) return false;        // Windows 分隔符
  return true;
}

void StaticFileCache::clear() {
  pthread_rwlock_wrlock(&rwlock_);
  cache_.clear();
  totalBytes_ = 0;
  pthread_rwlock_unlock(&rwlock_);
  // 让所有线程的本地缓存失效
  generation_.fetch_add(1, std::memory_order_release);
}

FileCacheStatus StaticFileCache::get(
    const std::string& path,
    const std::string& contentType,
    std::shared_ptr<const CachedFile>& out) {
  if (!isSafePath(path)) {
    return FileCacheStatus::MISS_NOT_FOUND;
  }
  const unsigned long long gen = generation_.load(std::memory_order_acquire);

  // ① 线程本地缓存命中则直接使用
  bool hasLocal =
      (tlEntry.generation == gen && tlEntry.file && tlEntry.path == path);

  if (!hasLocal) {
    // ② 全局缓存：读锁查表
    std::shared_ptr<const CachedFile> hit;
    {
      pthread_rwlock_rdlock(&rwlock_);
      auto it = cache_.find(path);
      if (it != cache_.end()) hit = it->second;
      pthread_rwlock_unlock(&rwlock_);
    }

    if (hit) {
      tlEntry.generation = gen;
      tlEntry.path = path;
      tlEntry.file = cloneEntry(*hit);
      tlEntry.lastCheckMs = hit->lastCheckMs.load(std::memory_order_relaxed);
    } else {
      // ③ 未命中：读文件并插入全局缓存，同时填线程本地缓存
      std::shared_ptr<const CachedFile> fresh;
      FileCacheStatus st = loadAndInsert(path, contentType, fresh);
      if (st != FileCacheStatus::HIT) {
        out = nullptr;
        return st;
      }
      tlEntry.generation = gen;
      tlEntry.path = path;
      tlEntry.file = cloneEntry(*fresh);
      tlEntry.lastCheckMs = fresh->lastCheckMs.load(std::memory_order_relaxed);
    }
  }

  // ④ 线程本地条目按固定间隔校验 mtime，文件改动/删除后自动失效
  long long now = nowMs();
  if (now - tlEntry.lastCheckMs >= kRevalidateMs) {
    tlEntry.lastCheckMs = now;
    struct stat sb;
    if (::stat(path.c_str(), &sb) < 0) {
      tlEntry.file.reset();
      tlEntry.path.clear();
      pthread_rwlock_wrlock(&rwlock_);
      auto it = cache_.find(path);
      if (it != cache_.end()) {
        totalBytes_ -= it->second->size;
        cache_.erase(it);
      }
      pthread_rwlock_unlock(&rwlock_);
      out = nullptr;
      return FileCacheStatus::MISS_NOT_FOUND;
    }
    if (!S_ISREG(sb.st_mode) ||
        sb.st_mtim.tv_sec * 1000000000LL + sb.st_mtim.tv_nsec !=
            tlEntry.file->mtimeNs) {
      // 文件被修改：刷新全局缓存，并给本线程重新克隆一份
      std::shared_ptr<const CachedFile> fresh;
      FileCacheStatus st = loadAndInsert(path, contentType, fresh, true);
      if (st != FileCacheStatus::HIT) {
        tlEntry.file.reset();
        tlEntry.path.clear();
        out = nullptr;
        return st;
      }
      tlEntry.file = cloneEntry(*fresh);
      tlEntry.lastCheckMs = now;
    }
  }

  out = tlEntry.file;
  return FileCacheStatus::HIT;
}

FileCacheStatus StaticFileCache::loadAndInsert(
    const std::string& path,
    const std::string& contentType,
    std::shared_ptr<const CachedFile>& out,
    bool replaceExisting) {
  // 读文件（不持锁，避免阻塞其他线程）
  int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    return (errno == ENOENT) ? FileCacheStatus::MISS_NOT_FOUND
                             : FileCacheStatus::MISS_ERROR;
  }

  struct stat sb;
  if (fstat(fd, &sb) < 0 || !S_ISREG(sb.st_mode)) {
    ::close(fd);
    return FileCacheStatus::MISS_NOT_FOUND;
  }
  if (static_cast<size_t>(sb.st_size) > kMaxFileSize) {
    ::close(fd);
    return FileCacheStatus::MISS_TOO_LARGE;  // 大文件交给原 mmap 路径
  }

  auto entry = std::make_shared<CachedFile>();
  entry->size = static_cast<size_t>(sb.st_size);
  entry->mtimeNs = sb.st_mtim.tv_sec * 1000000000LL + sb.st_mtim.tv_nsec;
  entry->body.resize(entry->size);

  size_t done = 0;
  while (done < entry->size) {
    ssize_t n = ::read(fd, &entry->body[done], entry->size - done);
    if (n > 0) {
      done += static_cast<size_t>(n);
    } else if (n == 0) {
      break;
    } else {
      if (errno == EINTR) continue;
      ::close(fd);
      return FileCacheStatus::MISS_ERROR;
    }
  }
  ::close(fd);
  entry->body.resize(done);
  entry->size = done;
  buildHeaders(*entry, contentType);
  entry->lastCheckMs.store(nowMs(), std::memory_order_relaxed);

  // 写锁 + 双重检查：防止多个线程同时加载同一文件
  pthread_rwlock_wrlock(&rwlock_);
  auto it2 = cache_.find(path);
  if (it2 != cache_.end()) {
    if (!replaceExisting) {
      out = it2->second;
      pthread_rwlock_unlock(&rwlock_);
      return FileCacheStatus::HIT;
    }
    // 已失效的旧条目：替换内容并修正总容量
    totalBytes_ -= it2->second->size;
    it2->second = std::shared_ptr<const CachedFile>(entry);
    totalBytes_ += entry->size;
    out = entry;
    pthread_rwlock_unlock(&rwlock_);
    return FileCacheStatus::HIT;
  }

  if (totalBytes_ + entry->size > kMaxTotalBytes) {
    cache_.clear();  // 简化策略：超限全部清空
    totalBytes_ = 0;
  }
  cache_.emplace(path, std::shared_ptr<const CachedFile>(entry));
  totalBytes_ += entry->size;
  out = entry;
  pthread_rwlock_unlock(&rwlock_);
  return FileCacheStatus::HIT;
}
