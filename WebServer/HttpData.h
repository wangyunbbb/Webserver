// @Author Lin Ya
// @Email xxbbb@vip.qq.com
#pragma once
#include <sys/epoll.h>
#include <sys/types.h>
#include <unistd.h>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include "StaticFileCache.h"
#include "Timer.h"


class EventLoop;
class TimerNode;
class Channel;

enum ProcessState {
  STATE_PARSE_URI = 1,
  STATE_PARSE_HEADERS,
  STATE_RECV_BODY,
  STATE_ANALYSIS,
  STATE_FINISH
};

enum URIState {
  PARSE_URI_AGAIN = 1,
  PARSE_URI_ERROR,
  PARSE_URI_SUCCESS,
};

enum HeaderState {
  PARSE_HEADER_SUCCESS = 1,
  PARSE_HEADER_AGAIN,
  PARSE_HEADER_ERROR
};

enum AnalysisState { ANALYSIS_SUCCESS = 1, ANALYSIS_ERROR };

enum ParseState {
  H_START = 0,
  H_KEY,
  H_COLON,
  H_SPACES_AFTER_COLON,
  H_VALUE,
  H_CR,
  H_LF,
  H_END_CR,
  H_END_LF
};

enum ConnectionState { H_CONNECTED = 0, H_DISCONNECTING, H_DISCONNECTED };

enum HttpMethod { METHOD_POST = 1, METHOD_GET, METHOD_HEAD };

enum HttpVersion { HTTP_10 = 1, HTTP_11 };

class MimeType {
 private:
  static void init();
  static std::unordered_map<std::string, std::string> mime;
  MimeType();
  MimeType(const MimeType &m);

 public:
  static const std::string &getMime(const char *suffix);

 private:
  static pthread_once_t once_control;
};

class HttpData : public std::enable_shared_from_this<HttpData> {
 public:
  HttpData(EventLoop *loop, int connfd);
  ~HttpData();
  void reset();
  void seperateTimer();
  void linkTimer(std::shared_ptr<TimerNode> mtimer) {
    // shared_ptr重载了bool, 但weak_ptr没有
    timer_ = mtimer;
  }
  std::shared_ptr<Channel> getChannel() { return channel_; }
  EventLoop *getLoop() { return loop_; }
  void handleClose();
  void newEvent();

 private:
  EventLoop *loop_;
  std::shared_ptr<Channel> channel_;
  int fd_;
  std::string inBuffer_;
  std::string outBuffer_;
  // 缓存命中时，响应头和正文都直接引用缓存条目，handleWrite 用 writev 发送
  std::shared_ptr<const CachedFile> cachedFile_;
  const std::string* cachedHeader_ = nullptr;
  size_t cachedHeaderSent_ = 0;
  size_t cachedBodySent_ = 0;
  size_t cachedBodyLen_ = 0;
  // 大文件：响应头发完后用 sendfile 零拷贝发送，不把正文拷进用户态
  int fileFd_ = -1;
  off_t fileOffset_ = 0;
  size_t fileRemain_ = 0;
  // parseHeaders 跨多次调用需要保留的字段下标（数据分批到达时）
  int keyStart_ = -1, keyEnd_ = -1, valueStart_ = -1, valueEnd_ = -1;
  // 定时器节流：1 秒内且超时类型没变时不重建 TimerNode
  std::chrono::steady_clock::time_point lastTimerUpdate_;
  int lastTimerTimeout_ = 0;
  bool error_;
  ConnectionState connectionState_;

  HttpMethod method_;
  HttpVersion HTTPVersion_;
  std::string fileName_;
  std::string path_;
  int nowReadPos_;
  ProcessState state_;
  ParseState hState_;
  bool keepAlive_;
  // 用 vector 代替 map：HTTP 头只有几个字段，线性查找更快且少节点分配
  std::vector<std::pair<std::string, std::string>> headers_;
  std::weak_ptr<TimerNode> timer_;

  void handleRead();
  void handleWrite();
  void handleConn();
  void handleError(int fd, int err_num, std::string short_msg);
  URIState parseURI();
  HeaderState parseHeaders();
  AnalysisState analysisRequest();
  const std::string* headerValue(const std::string& key) const;
  int nextTimerTimeout(int timeout);
  void continuePipelineIfNeeded();
};