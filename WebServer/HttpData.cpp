// @Author Lin Ya
// @Email xxbbb@vip.qq.com
#include "HttpData.h"
#include "config.h"
#include <errno.h>
// 定义在 HttpData.cpp：这样 WebServer / LoggingTest / HTTPClient 三个目标都能链接到
bool g_requestLog = false;
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/sendfile.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <iostream>
#include "Channel.h"
#include "EventLoop.h"
#include "StaticFileCache.h"
#include "Util.h"
#include "time.h"

using namespace std;

pthread_once_t MimeType::once_control = PTHREAD_ONCE_INIT;
std::unordered_map<std::string, std::string> MimeType::mime;

const __uint32_t DEFAULT_EVENT = EPOLLIN | EPOLLET | EPOLLONESHOT;
const int DEFAULT_EXPIRED_TIME = 2000;              // ms
const int DEFAULT_KEEP_ALIVE_TIME = 5 * 60 * 1000;  // ms

char favicon[555] = {
    '\x89', 'P',    'N',    'G',    '\xD',  '\xA',  '\x1A', '\xA',  '\x0',
    '\x0',  '\x0',  '\xD',  'I',    'H',    'D',    'R',    '\x0',  '\x0',
    '\x0',  '\x10', '\x0',  '\x0',  '\x0',  '\x10', '\x8',  '\x6',  '\x0',
    '\x0',  '\x0',  '\x1F', '\xF3', '\xFF', 'a',    '\x0',  '\x0',  '\x0',
    '\x19', 't',    'E',    'X',    't',    'S',    'o',    'f',    't',
    'w',    'a',    'r',    'e',    '\x0',  'A',    'd',    'o',    'b',
    'e',    '\x20', 'I',    'm',    'a',    'g',    'e',    'R',    'e',
    'a',    'd',    'y',    'q',    '\xC9', 'e',    '\x3C', '\x0',  '\x0',
    '\x1',  '\xCD', 'I',    'D',    'A',    'T',    'x',    '\xDA', '\x94',
    '\x93', '9',    'H',    '\x3',  'A',    '\x14', '\x86', '\xFF', '\x5D',
    'b',    '\xA7', '\x4',  'R',    '\xC4', 'm',    '\x22', '\x1E', '\xA0',
    'F',    '\x24', '\x8',  '\x16', '\x16', 'v',    '\xA',  '6',    '\xBA',
    'J',    '\x9A', '\x80', '\x8',  'A',    '\xB4', 'q',    '\x85', 'X',
    '\x89', 'G',    '\xB0', 'I',    '\xA9', 'Q',    '\x24', '\xCD', '\xA6',
    '\x8',  '\xA4', 'H',    'c',    '\x91', 'B',    '\xB',  '\xAF', 'V',
    '\xC1', 'F',    '\xB4', '\x15', '\xCF', '\x22', 'X',    '\x98', '\xB',
    'T',    'H',    '\x8A', 'd',    '\x93', '\x8D', '\xFB', 'F',    'g',
    '\xC9', '\x1A', '\x14', '\x7D', '\xF0', 'f',    'v',    'f',    '\xDF',
    '\x7C', '\xEF', '\xE7', 'g',    'F',    '\xA8', '\xD5', 'j',    'H',
    '\x24', '\x12', '\x2A', '\x0',  '\x5',  '\xBF', 'G',    '\xD4', '\xEF',
    '\xF7', '\x2F', '6',    '\xEC', '\x12', '\x20', '\x1E', '\x8F', '\xD7',
    '\xAA', '\xD5', '\xEA', '\xAF', 'I',    '5',    'F',    '\xAA', 'T',
    '\x5F', '\x9F', '\x22', 'A',    '\x2A', '\x95', '\xA',  '\x83', '\xE5',
    'r',    '9',    'd',    '\xB3', 'Y',    '\x96', '\x99', 'L',    '\x6',
    '\xE9', 't',    '\x9A', '\x25', '\x85', '\x2C', '\xCB', 'T',    '\xA7',
    '\xC4', 'b',    '1',    '\xB5', '\x5E', '\x0',  '\x3',  'h',    '\x9A',
    '\xC6', '\x16', '\x82', '\x20', 'X',    'R',    '\x14', 'E',    '6',
    'S',    '\x94', '\xCB', 'e',    'x',    '\xBD', '\x5E', '\xAA', 'U',
    'T',    '\x23', 'L',    '\xC0', '\xE0', '\xE2', '\xC1', '\x8F', '\x0',
    '\x9E', '\xBC', '\x9',  'A',    '\x7C', '\x3E', '\x1F', '\x83', 'D',
    '\x22', '\x11', '\xD5', 'T',    '\x40', '\x3F', '8',    '\x80', 'w',
    '\xE5', '3',    '\x7',  '\xB8', '\x5C', '\x2E', 'H',    '\x92', '\x4',
    '\x87', '\xC3', '\x81', '\x40', '\x20', '\x40', 'g',    '\x98', '\xE9',
    '6',    '\x1A', '\xA6', 'g',    '\x15', '\x4',  '\xE3', '\xD7', '\xC8',
    '\xBD', '\x15', '\xE1', 'i',    '\xB7', 'C',    '\xAB', '\xEA', 'x',
    '\x2F', 'j',    'X',    '\x92', '\xBB', '\x18', '\x20', '\x9F', '\xCF',
    '3',    '\xC3', '\xB8', '\xE9', 'N',    '\xA7', '\xD3', 'l',    'J',
    '\x0',  'i',    '6',    '\x7C', '\x8E', '\xE1', '\xFE', 'V',    '\x84',
    '\xE7', '\x3C', '\x9F', 'r',    '\x2B', '\x3A', 'B',    '\x7B', '7',
    'f',    'w',    '\xAE', '\x8E', '\xE',  '\xF3', '\xBD', 'R',    '\xA9',
    'd',    '\x2',  'B',    '\xAF', '\x85', '2',    'f',    'F',    '\xBA',
    '\xC',  '\xD9', '\x9F', '\x1D', '\x9A', 'l',    '\x22', '\xE6', '\xC7',
    '\x3A', '\x2C', '\x80', '\xEF', '\xC1', '\x15', '\x90', '\x7',  '\x93',
    '\xA2', '\x28', '\xA0', 'S',    'j',    '\xB1', '\xB8', '\xDF', '\x29',
    '5',    'C',    '\xE',  '\x3F', 'X',    '\xFC', '\x98', '\xDA', 'y',
    'j',    'P',    '\x40', '\x0',  '\x87', '\xAE', '\x1B', '\x17', 'B',
    '\xB4', '\x3A', '\x3F', '\xBE', 'y',    '\xC7', '\xA',  '\x26', '\xB6',
    '\xEE', '\xD9', '\x9A', '\x60', '\x14', '\x93', '\xDB', '\x8F', '\xD',
    '\xA',  '\x2E', '\xE9', '\x23', '\x95', '\x29', 'X',    '\x0',  '\x27',
    '\xEB', 'n',    'V',    'p',    '\xBC', '\xD6', '\xCB', '\xD6', 'G',
    '\xAB', '\x3D', 'l',    '\x7D', '\xB8', '\xD2', '\xDD', '\xA0', '\x60',
    '\x83', '\xBA', '\xEF', '\x5F', '\xA4', '\xEA', '\xCC', '\x2',  'N',
    '\xAE', '\x5E', 'p',    '\x1A', '\xEC', '\xB3', '\x40', '9',    '\xAC',
    '\xFE', '\xF2', '\x91', '\x89', 'g',    '\x91', '\x85', '\x21', '\xA8',
    '\x87', '\xB7', 'X',    '\x7E', '\x7E', '\x85', '\xBB', '\xCD', 'N',
    'N',    'b',    't',    '\x40', '\xFA', '\x93', '\x89', '\xEC', '\x1E',
    '\xEC', '\x86', '\x2',  'H',    '\x26', '\x93', '\xD0', 'u',    '\x1D',
    '\x7F', '\x9',  '2',    '\x95', '\xBF', '\x1F', '\xDB', '\xD7', 'c',
    '\x8A', '\x1A', '\xF7', '\x5C', '\xC1', '\xFF', '\x22', 'J',    '\xC3',
    '\x87', '\x0',  '\x3',  '\x0',  'K',    '\xBB', '\xF8', '\xD6', '\x2A',
    'v',    '\x98', 'I',    '\x0',  '\x0',  '\x0',  '\x0',  'I',    'E',
    'N',    'D',    '\xAE', 'B',    '\x60', '\x82',
};

void MimeType::init() {
  mime[".html"] = "text/html";
  mime[".avi"] = "video/x-msvideo";
  mime[".bmp"] = "image/bmp";
  mime[".c"] = "text/plain";
  mime[".doc"] = "application/msword";
  mime[".gif"] = "image/gif";
  mime[".gz"] = "application/x-gzip";
  mime[".htm"] = "text/html";
  mime[".ico"] = "image/x-icon";
  mime[".jpg"] = "image/jpeg";
  mime[".png"] = "image/png";
  mime[".txt"] = "text/plain";
  mime[".mp3"] = "audio/mp3";
  mime["default"] = "text/html";
}

const std::string &MimeType::getMime(const char *suffix) {
  pthread_once(&once_control, MimeType::init);
  auto it = mime.find(std::string(suffix));
  if (it == mime.end()) return mime["default"];
  return it->second;
}

HttpData::HttpData(EventLoop *loop, int connfd)
    : loop_(loop),
      channel_(new Channel(loop, connfd)),
      fd_(connfd),
      error_(false),
      connectionState_(H_CONNECTED),
      method_(METHOD_GET),
      HTTPVersion_(HTTP_11),
      nowReadPos_(0),
      state_(STATE_PARSE_URI),
      hState_(H_START),
      keepAlive_(false) {
  // loop_->queueInLoop(bind(&HttpData::setHandlers, this));
  channel_->setReadHandler(bind(&HttpData::handleRead, this));
  channel_->setWriteHandler(bind(&HttpData::handleWrite, this));
  channel_->setConnHandler(bind(&HttpData::handleConn, this));
  channel_->setErrorHandler(bind(&HttpData::handleClose, this));
}

void HttpData::reset() {
  // 缓冲区不再每解析一段就回搬：已消费的前缀在这里一次性移走，
  // 剩下的（流水线请求）保留给下一次 handleRead
  if (nowReadPos_ > 0) {
    if (nowReadPos_ >= inBuffer_.size())
      inBuffer_.clear();
    else
      inBuffer_.erase(0, nowReadPos_);
  }
  fileName_.clear();
  path_.clear();
  nowReadPos_ = 0;
  state_ = STATE_PARSE_URI;
  hState_ = H_START;
  headers_.clear();
  keyStart_ = keyEnd_ = valueStart_ = valueEnd_ = -1;
  // keepAlive_ = false;
  if (timer_.lock()) {
    shared_ptr<TimerNode> my_timer(timer_.lock());
    my_timer->clearReq();
    timer_.reset();
  }
}

void HttpData::seperateTimer() {
  // cout << "seperateTimer" << endl;
  if (timer_.lock()) {
    shared_ptr<TimerNode> my_timer(timer_.lock());
    my_timer->clearReq();
    timer_.reset();
  }
}

void HttpData::handleRead() {
  __uint32_t &events_ = channel_->getEvents();
  do {
    bool zero = false;
    int read_num = readn(fd_, inBuffer_, zero);
    if (g_requestLog) LOG << "Request: " << inBuffer_;
    if (connectionState_ == H_DISCONNECTING) {
      inBuffer_.clear();
      break;
    }
    // cout << inBuffer_ << endl;
    if (read_num < 0) {
      perror("1");
      error_ = true;
      handleError(fd_, 400, "Bad Request");
      break;
    }
    // else if (read_num == 0)
    // {
    //     error_ = true;
    //     break;
    // }
    else if (zero) {
      // 有请求出现但是读不到数据，可能是Request
      // Aborted，或者来自网络的数据没有达到等原因
      // 最可能是对端已经关闭了，统一按照对端已经关闭处理
      // error_ = true;
      connectionState_ = H_DISCONNECTING;
      if (read_num == 0) {
        // error_ = true;
        break;
      }
      // cout << "readnum == 0" << endl;
    }

    if (state_ == STATE_PARSE_URI) {
      URIState flag = this->parseURI();
      if (flag == PARSE_URI_AGAIN)
        break;
      else if (flag == PARSE_URI_ERROR) {
        perror("2");
        LOG << "FD = " << fd_ << "," << inBuffer_ << "******";
        inBuffer_.clear();
        error_ = true;
        handleError(fd_, 400, "Bad Request");
        break;
      } else
        state_ = STATE_PARSE_HEADERS;
    }
    if (state_ == STATE_PARSE_HEADERS) {
      HeaderState flag = this->parseHeaders();
      if (flag == PARSE_HEADER_AGAIN)
        break;
      else if (flag == PARSE_HEADER_ERROR) {
        perror("3");
        error_ = true;
        handleError(fd_, 400, "Bad Request");
        break;
      }
      if (method_ == METHOD_POST) {
        // POST方法准备
        state_ = STATE_RECV_BODY;
      } else {
        state_ = STATE_ANALYSIS;
      }
    }
    if (state_ == STATE_RECV_BODY) {
      int content_length = -1;
      const std::string* contentLength = headerValue("Content-length");
      if (contentLength) {
        content_length = stoi(*contentLength);
      } else {
        // cout << "(state_ == STATE_RECV_BODY)" << endl;
        error_ = true;
        handleError(fd_, 400, "Bad Request: Lack of argument (Content-length)");
        break;
      }
      if (static_cast<int>(inBuffer_.size() - nowReadPos_) < content_length) break;
      state_ = STATE_ANALYSIS;
    }
    if (state_ == STATE_ANALYSIS) {
      AnalysisState flag = this->analysisRequest();
      if (flag == ANALYSIS_SUCCESS) {
        state_ = STATE_FINISH;
        break;
      } else {
        // cout << "state_ == STATE_ANALYSIS" << endl;
        error_ = true;
        break;
      }
    }
  } while (false);
  // cout << "state_=" << state_ << endl;
  if (!error_) {
    if (outBuffer_.size() > 0 || cachedFile_ || fileFd_ >= 0) {
      handleWrite();
      // events_ |= EPOLLOUT;
    }
    // error_ may change
    if (!error_ && state_ == STATE_FINISH) {
      this->reset();
      continuePipelineIfNeeded();

      // if ((keepAlive_ || inBuffer_.size() > 0) && connectionState_ ==
      // H_CONNECTED)
      // {
      //     this->reset();
      //     events_ |= EPOLLIN;
      // }
    } else if (!error_ && connectionState_ != H_DISCONNECTED)
      events_ |= EPOLLIN;
  }
}

void HttpData::handleWrite() {
  if (!error_ && connectionState_ != H_DISCONNECTED) {
    __uint32_t &events_ = channel_->getEvents();

    // 缓存命中：response header 与 body 都预存在 CachedFile 里，
    // 用 writev 一次发出，不做任何拷贝
    if (cachedFile_) {
      const std::string& hdr = *cachedHeader_;
      size_t hdrLeft = hdr.size() - cachedHeaderSent_;
      size_t bodyLeft = cachedBodyLen_ - cachedBodySent_;
      struct iovec iov[2];
      iov[0].iov_base =
          hdrLeft ? const_cast<char *>(hdr.data() + cachedHeaderSent_) : nullptr;
      iov[0].iov_len = hdrLeft;
      iov[1].iov_base =
          bodyLeft ? const_cast<char *>(cachedFile_->body.data() + cachedBodySent_)
                   : nullptr;
      iov[1].iov_len = bodyLeft;

      ssize_t n;
      do {
        n = writev(fd_, iov, 2);
      } while (n < 0 && errno == EINTR);

      if (n < 0) {
        if (errno != EAGAIN) {
          perror("writev");
          events_ = 0;
          error_ = true;
          return;
        }
      } else {
        size_t written = static_cast<size_t>(n);
        if (written < hdrLeft) {
          cachedHeaderSent_ += written;
        } else {
          cachedHeaderSent_ = hdr.size();
          cachedBodySent_ += written - hdrLeft;
        }
      }

      if (cachedHeaderSent_ >= hdr.size() && cachedBodySent_ >= cachedBodyLen_) {
        cachedFile_.reset();
        cachedHeader_ = nullptr;
        cachedHeaderSent_ = cachedBodySent_ = cachedBodyLen_ = 0;
      }
      if (cachedFile_) events_ |= EPOLLOUT;
      else continuePipelineIfNeeded();
      return;
    }

    if (outBuffer_.size() > 0) {
      if (writen(fd_, outBuffer_) < 0) {
        perror("writen");
        events_ = 0;
        error_ = true;
        return;
      }
    }

    // 大文件：响应头发完后用 sendfile 零拷贝发送正文
    if (outBuffer_.empty() && fileFd_ >= 0) {
      while (fileRemain_ > 0) {
        ssize_t n = sendfile(fd_, fileFd_, &fileOffset_, fileRemain_);
        if (n > 0) {
          fileRemain_ -= static_cast<size_t>(n);
        } else if (n == 0) {
          break;
        } else {
          if (errno == EINTR) continue;
          if (errno == EAGAIN) break;
          perror("sendfile");
          events_ = 0;
          error_ = true;
          break;
        }
      }
      if (!error_ && fileRemain_ == 0) {
        ::close(fileFd_);
        fileFd_ = -1;
      }
    }

    if (!error_ && (outBuffer_.size() > 0 || fileFd_ >= 0)) events_ |= EPOLLOUT;
    if (!error_ && outBuffer_.empty() && fileFd_ < 0)
      continuePipelineIfNeeded();
  }
}

void HttpData::continuePipelineIfNeeded() {
  // 上一条响应已完整发出，且缓冲区里还有流水线中的下一个请求时，继续解析
  if (outBuffer_.empty() && !cachedFile_ && fileFd_ < 0 &&
      state_ == STATE_PARSE_URI && nowReadPos_ == 0 &&
      connectionState_ == H_CONNECTED && !inBuffer_.empty()) {
    handleRead();
  }
}

int HttpData::nextTimerTimeout(int timeout) {
  auto now = std::chrono::steady_clock::now();
  // 1 秒内且超时类型没变：沿用旧定时器，不重建 TimerNode（省掉一次分配 + 堆操作）
  if (lastTimerTimeout_ == timeout &&
      now - lastTimerUpdate_ < std::chrono::milliseconds(1000)) {
    return 0;
  }
  seperateTimer();
  lastTimerUpdate_ = now;
  lastTimerTimeout_ = timeout;
  return timeout;
}

void HttpData::handleConn() {
  __uint32_t &events_ = channel_->getEvents();
  if (!error_ && connectionState_ == H_CONNECTED) {
    if (events_ != 0) {
      int timeout = DEFAULT_EXPIRED_TIME;
      if (keepAlive_) timeout = DEFAULT_KEEP_ALIVE_TIME;
      if ((events_ & EPOLLIN) && (events_ & EPOLLOUT)) {
        events_ = __uint32_t(0);
        events_ |= EPOLLOUT;
      }
      // events_ |= (EPOLLET | EPOLLONESHOT);
      events_ |= EPOLLET;
      loop_->updatePoller(channel_, nextTimerTimeout(timeout));

    } else if (keepAlive_) {
      events_ |= (EPOLLIN | EPOLLET);
      // events_ |= (EPOLLIN | EPOLLET | EPOLLONESHOT);
      int timeout = DEFAULT_KEEP_ALIVE_TIME;
      loop_->updatePoller(channel_, nextTimerTimeout(timeout));
    } else {
      // cout << "close normally" << endl;
      // loop_->shutdown(channel_);
      // loop_->runInLoop(bind(&HttpData::handleClose, shared_from_this()));
      events_ |= (EPOLLIN | EPOLLET);
      // events_ |= (EPOLLIN | EPOLLET | EPOLLONESHOT);
      int timeout = (DEFAULT_KEEP_ALIVE_TIME >> 1);
      loop_->updatePoller(channel_, nextTimerTimeout(timeout));
    }
  } else if (!error_ && connectionState_ == H_DISCONNECTING &&
             (events_ & EPOLLOUT)) {
    seperateTimer();
    events_ = (EPOLLOUT | EPOLLET);
  } else {
    seperateTimer();
    // cout << "close with errors" << endl;
    loop_->runInLoop(bind(&HttpData::handleClose, shared_from_this()));
  }
}

URIState HttpData::parseURI() {
  string &str = inBuffer_;
  // 读到完整的请求行再开始解析请求
  size_t pos = str.find('\r', nowReadPos_);
  if (pos == string::npos) {
    return PARSE_URI_AGAIN;
  }
  const size_t line_end = pos;   // 请求行结束位置（不含 '\r'）

  // Method：只在前 line_end 个字符里找
  size_t posGet = str.find("GET", 0);
  size_t posPost = str.find("POST", 0);
  size_t posHead = str.find("HEAD", 0);
  if (posGet != string::npos && posGet > line_end) posGet = string::npos;
  if (posPost != string::npos && posPost > line_end) posPost = string::npos;
  if (posHead != string::npos && posHead > line_end) posHead = string::npos;

  if (posGet != string::npos) {
    pos = posGet;
    method_ = METHOD_GET;
  } else if (posPost != string::npos) {
    pos = posPost;
    method_ = METHOD_POST;
  } else if (posHead != string::npos) {
    pos = posHead;
    method_ = METHOD_HEAD;
  } else {
    return PARSE_URI_ERROR;
  }

  // filename：直接 assign 到 fileName_，不产生临时 string
  pos = str.find("/", pos);
  if (pos == string::npos || pos > line_end) {
    fileName_ = "index.html";
    HTTPVersion_ = HTTP_11;
    nowReadPos_ = line_end + 1;
    return PARSE_URI_SUCCESS;
  } else {
    size_t _pos = str.find(' ', pos);
    if (_pos == string::npos || _pos > line_end)
      return PARSE_URI_ERROR;
    else {
      if (_pos - pos > 1) {
        fileName_.assign(str, pos + 1, _pos - pos - 1);
        size_t __pos = fileName_.find('?');
        if (__pos != string::npos) {
          fileName_.resize(__pos);
        }
      }

      else
        fileName_ = "index.html";
    }
    pos = _pos;
  }
  // cout << "fileName_: " << fileName_ << endl;
  // HTTP 版本号：直接比较，不创建临时 string
  pos = str.find("/", pos);
  if (pos == string::npos || pos > line_end)
    return PARSE_URI_ERROR;
  else {
    if (line_end - pos <= 3)
      return PARSE_URI_ERROR;
    else {
      if (str.compare(pos + 1, 3, "1.0") == 0)
        HTTPVersion_ = HTTP_10;
      else if (str.compare(pos + 1, 3, "1.1") == 0)
        HTTPVersion_ = HTTP_11;
      else
        return PARSE_URI_ERROR;
    }
  }
  // 去掉请求行（含 '\r'），与原来 str = str.substr(pos + 1) 语义一致
  nowReadPos_ = line_end + 1;
  return PARSE_URI_SUCCESS;
}

HeaderState HttpData::parseHeaders() {
  string &str = inBuffer_;
  bool notFinish = true;
  // 不再每解析一行就 erase：从上次解析到的偏移继续，
  // 已解析数据统一在 reset() 里一次性移走
  size_t i = nowReadPos_;
  for (; i < str.size() && notFinish; ++i) {
    const char c = str[i];
    switch (hState_) {
      case H_START: {
        if (c == '\n' || c == '\r') break;
        hState_ = H_KEY;
        keyStart_ = static_cast<int>(i);
        break;
      }
      case H_KEY: {
        if (c == ':') {
          keyEnd_ = static_cast<int>(i);
          if (keyEnd_ <= keyStart_) return PARSE_HEADER_ERROR;
          hState_ = H_COLON;
        } else if (c == '\n' || c == '\r')
          return PARSE_HEADER_ERROR;
        break;
      }
      case H_COLON: {
        if (c == ' ') {
          hState_ = H_SPACES_AFTER_COLON;
        } else
          return PARSE_HEADER_ERROR;
        break;
      }
      case H_SPACES_AFTER_COLON: {
        hState_ = H_VALUE;
        valueStart_ = static_cast<int>(i);
        break;
      }
      case H_VALUE: {
        if (c == '\r') {
          hState_ = H_CR;
          valueEnd_ = static_cast<int>(i);
          if (valueEnd_ <= valueStart_) return PARSE_HEADER_ERROR;
        } else if (static_cast<int>(i) - valueStart_ > 255)
          return PARSE_HEADER_ERROR;
        break;
      }
      case H_CR: {
        if (c == '\n') {
          hState_ = H_LF;
          headers_.emplace_back(
              std::string(str.begin() + keyStart_, str.begin() + keyEnd_),
              std::string(str.begin() + valueStart_, str.begin() + valueEnd_));
        } else
          return PARSE_HEADER_ERROR;
        break;
      }
      case H_LF: {
        if (c == '\r') {
          hState_ = H_END_CR;
        } else {
          keyStart_ = static_cast<int>(i);
          hState_ = H_KEY;
        }
        break;
      }
      case H_END_CR: {
        if (c == '\n') {
          hState_ = H_END_LF;
          notFinish = false;   // 头部结束；当前 '\n' 已处理完，不再向后多读一个字节
        } else
          return PARSE_HEADER_ERROR;
        break;
      }
      case H_END_LF: {
        notFinish = false;
        break;
      }
    }
  }
  nowReadPos_ = i;
  if (hState_ == H_END_LF) return PARSE_HEADER_SUCCESS;
  return PARSE_HEADER_AGAIN;
}

AnalysisState HttpData::analysisRequest() {
  if (method_ == METHOD_POST) {
    // ------------------------------------------------------
    // My CV stitching handler which requires OpenCV library
    // ------------------------------------------------------
    // string header;
    // header += string("HTTP/1.1 200 OK\r\n");
    // if(headers_.find("Connection") != headers_.end() &&
    // headers_["Connection"] == "Keep-Alive")
    // {
    //     keepAlive_ = true;
    //     header += string("Connection: Keep-Alive\r\n") + "Keep-Alive:
    //     timeout=" + to_string(DEFAULT_KEEP_ALIVE_TIME) + "\r\n";
    // }
    // int length = stoi(headers_["Content-length"]);
    // vector<char> data(inBuffer_.begin(), inBuffer_.begin() + length);
    // Mat src = imdecode(data, CV_LOAD_IMAGE_ANYDEPTH|CV_LOAD_IMAGE_ANYCOLOR);
    // //imwrite("receive.bmp", src);
    // Mat res = stitch(src);
    // vector<uchar> data_encode;
    // imencode(".png", res, data_encode);
    // header += string("Content-length: ") + to_string(data_encode.size()) +
    // "\r\n\r\n";
    // outBuffer_ += header + string(data_encode.begin(), data_encode.end());
    // inBuffer_ = inBuffer_.substr(length);
    // return ANALYSIS_SUCCESS;
  } else if (method_ == METHOD_GET || method_ == METHOD_HEAD) {
    keepAlive_ = false;   // 每个请求重新判断，防止沿用上一个请求的值
    const std::string* connection = headerValue("Connection");
    if (connection &&
        (*connection == "Keep-Alive" || *connection == "keep-alive")) {
      keepAlive_ = true;
    }

    // echo test
    if (fileName_ == "hello") {
      outBuffer_ =
          "HTTP/1.1 200 OK\r\nContent-type: text/plain\r\n\r\nHello World";
      return ANALYSIS_SUCCESS;
    }
    if (fileName_ == "favicon.ico") {
      std::string header("HTTP/1.1 200 OK\r\n");
      if (keepAlive_) {
        header += "Connection: Keep-Alive\r\nKeep-Alive: timeout=";
        header += to_string(DEFAULT_KEEP_ALIVE_TIME);
        header += "\r\n";
      }
      header += "Content-Type: image/png\r\n";
      header += "Content-Length: " + to_string(sizeof favicon) + "\r\n";
      header += "Server: LinYa's Web Server\r\n";
      header += "\r\n";
      outBuffer_ += header;
      outBuffer_ += string(favicon, favicon + sizeof favicon);
      return ANALYSIS_SUCCESS;
    }

    // 路径安全检查：拒绝绝对路径和 ".."，防止读工作目录之外的文件
    if (!StaticFileCache::isSafePath(fileName_)) {
      handleError(fd_, 404, "Not Found!");
      return ANALYSIS_ERROR;
    }

    // MIME 类型用 const 引用，不做字符串拷贝
    size_t dot_pos = fileName_.find_last_of('.');
    const std::string& filetype =
        (dot_pos == string::npos)
            ? MimeType::getMime("default")
            : MimeType::getMime(fileName_.c_str() + dot_pos);

    // 优先查内存缓存：命中时不构造 header，直接引用缓存里预生成的响应头
    std::shared_ptr<const CachedFile> cached;
    FileCacheStatus cacheStatus =
        StaticFileCache::instance().get(fileName_, filetype, cached);

    if (cacheStatus == FileCacheStatus::HIT) {
      cachedHeader_ =
          keepAlive_ ? &cached->headerKeepAlive : &cached->headerClose;
      cachedBodyLen_ = (method_ == METHOD_HEAD) ? 0 : cached->size;
      cachedFile_ = std::move(cached);
      cachedHeaderSent_ = 0;
      cachedBodySent_ = 0;
      return ANALYSIS_SUCCESS;
    }

    if (cacheStatus == FileCacheStatus::MISS_NOT_FOUND) {
      handleError(fd_, 404, "Not Found!");
      return ANALYSIS_ERROR;
    }

    // MISS_TOO_LARGE / MISS_ERROR：大文件走 sendfile 零拷贝发送
    cachedFile_.reset();
    cachedHeader_ = nullptr;
    cachedHeaderSent_ = cachedBodySent_ = cachedBodyLen_ = 0;
    struct stat sbuf;
    if (stat(fileName_.c_str(), &sbuf) < 0 || !S_ISREG(sbuf.st_mode)) {
      handleError(fd_, 404, "Not Found!");
      return ANALYSIS_ERROR;
    }

    // 只有未命中缓存的路径才构造响应头
    std::string header("HTTP/1.1 200 OK\r\n");
    if (keepAlive_) {
      header += "Connection: Keep-Alive\r\nKeep-Alive: timeout=";
      header += to_string(DEFAULT_KEEP_ALIVE_TIME);
      header += "\r\n";
    }
    header += "Content-Type: " + filetype + "\r\n";
    header += "Content-Length: " + to_string(sbuf.st_size) + "\r\n";
    header += "Server: LinYa's Web Server\r\n";
    header += "\r\n";
    outBuffer_ += header;

    if (method_ == METHOD_HEAD) return ANALYSIS_SUCCESS;

    int src_fd = open(fileName_.c_str(), O_RDONLY, 0);
    if (src_fd < 0) {
      outBuffer_.clear();
      handleError(fd_, 404, "Not Found!");
      return ANALYSIS_ERROR;
    }
    if (fileFd_ >= 0) {  // 理论上不应存在，保底清理
      ::close(fileFd_);
      fileFd_ = -1;
    }
    fileFd_ = src_fd;
    fileOffset_ = 0;
    fileRemain_ = static_cast<size_t>(sbuf.st_size);
    return ANALYSIS_SUCCESS;
  }
  return ANALYSIS_ERROR;
}

void HttpData::handleError(int fd, int err_num, string short_msg) {
  short_msg = " " + short_msg;
  char send_buff[4096];
  string body_buff, header_buff;
  body_buff += "<html><title>哎~出错了</title>";
  body_buff += "<body bgcolor=\"ffffff\">";
  body_buff += to_string(err_num) + short_msg;
  body_buff += "<hr><em> LinYa's Web Server</em>\n</body></html>";

  header_buff += "HTTP/1.1 " + to_string(err_num) + short_msg + "\r\n";
  header_buff += "Content-Type: text/html\r\n";
  header_buff += "Connection: Close\r\n";
  header_buff += "Content-Length: " + to_string(body_buff.size()) + "\r\n";
  header_buff += "Server: LinYa's Web Server\r\n";
  ;
  header_buff += "\r\n";
  // 错误处理不考虑writen不完的情况
  sprintf(send_buff, "%s", header_buff.c_str());
  writen(fd, send_buff, strlen(send_buff));
  sprintf(send_buff, "%s", body_buff.c_str());
  writen(fd, send_buff, strlen(send_buff));
}

void HttpData::handleClose() {
  if (connectionState_ == H_DISCONNECTED) return;
  // 先清掉定时器：TimerNode 持有 HttpData 的 shared_ptr，
  // 不清掉的话 fd 要等到超时（最长 5 分钟）才能关闭
  seperateTimer();
  connectionState_ = H_DISCONNECTED;
  if (fileFd_ >= 0) {
    ::close(fileFd_);
    fileFd_ = -1;
    fileRemain_ = 0;
  }
  shared_ptr<HttpData> guard(shared_from_this());
  loop_->removeFromPoller(channel_);
}

HttpData::~HttpData() {
  ::close(fd_);
  if (fileFd_ >= 0) {
    ::close(fileFd_);
    fileFd_ = -1;
  }
}

const std::string* HttpData::headerValue(const std::string& key) const {
  for (const auto& kv : headers_) {
    if (kv.first == key) return &kv.second;
  }
  return nullptr;
}

void HttpData::newEvent() {
  channel_->setEvents(DEFAULT_EVENT);
  lastTimerUpdate_ = std::chrono::steady_clock::now();
  lastTimerTimeout_ = DEFAULT_EXPIRED_TIME;
  loop_->addToPoller(channel_, DEFAULT_EXPIRED_TIME);
}
