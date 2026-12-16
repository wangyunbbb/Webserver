// StaticFileCache.h
// 静态文件内存缓存：把常用的静态文件内容缓存在内存中，
// 避免每个 HTTP 请求都执行 stat/open/mmap/munmap/close。
#pragma once

#include <pthread.h>
#include <atomic>
#include <cstddef>
#include <ctime>
#include <memory>
#include <string>
#include <unordered_map>

// 一个缓存条目：文件内容 + 字节数 + mtime + 预生成的 HTTP 响应头
struct CachedFile {
  std::string body;
  size_t size = 0;
  long long mtimeNs = 0;
  // 预生成的完整响应头（含最后的空行），避免每请求拼接字符串
  std::string headerClose;       // 不带 Connection 头
  std::string headerKeepAlive;   // 带 Connection: Keep-Alive
  // 上次做 mtime 校验的时间（单调时钟，毫秒）。mutable：缓存条目以 const 指针共享，
  // 校验时间只是元数据，不影响文件内容
  mutable std::atomic<long long> lastCheckMs{0};
};

// 查询结果，区分不同情况，方便调用方决定走缓存还是原来的 mmap 路径
enum class FileCacheStatus {
  HIT,             // 命中，或本次加载成功
  MISS_NOT_FOUND,  // 文件不存在 / 不是普通文件 / 非法路径
  MISS_TOO_LARGE,  // 超过单文件上限，调用方走原来的 mmap 路径
  MISS_ERROR       // 读取出错（权限、IO 等）
};

class StaticFileCache {
 public:
  static StaticFileCache& instance();

  // 路径安全检查：拒绝绝对路径、包含 ".." 或反斜杠的路径，
  // 防止通过 URL 读取工作目录之外的文件。
  static bool isSafePath(const std::string& path);

  // 命中或加载成功返回 HIT，out 指向缓存条目。
  // contentType：文件的 MIME 类型，用于预生成响应头。
  FileCacheStatus get(const std::string& path,
                      const std::string& contentType,
                      std::shared_ptr<const CachedFile>& out);

  // 清空缓存（例如开发时文件更新后手动调用）
  void clear();

 private:
  StaticFileCache();
  ~StaticFileCache();

  StaticFileCache(const StaticFileCache&) = delete;
  StaticFileCache& operator=(const StaticFileCache&) = delete;

  // 未命中（或已失效）时读文件并插入缓存。
  // replaceExisting=true 表示缓存里已有同一路径的旧条目，需要替换而不是直接返回旧条目。
  FileCacheStatus loadAndInsert(const std::string& path,
                                const std::string& contentType,
                                std::shared_ptr<const CachedFile>& out,
                                bool replaceExisting = false);

  std::unordered_map<std::string, std::shared_ptr<const CachedFile>> cache_;
  pthread_rwlock_t rwlock_;
  size_t totalBytes_;
  // clear() 时递增，线程本地缓存用它判断自己是否过期
  std::atomic<unsigned long long> generation_{0};

  static const size_t kMaxFileSize = 1024 * 1024;         // 单文件 1MB
  static const size_t kMaxTotalBytes = 64 * 1024 * 1024;  // 总容量 64MB
  static const long long kRevalidateMs = 1000;            // 每 1 秒校验一次 mtime
};
