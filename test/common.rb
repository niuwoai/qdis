# frozen_string_literal: true

# 测试公共模块：API、服务管理、颜色输出
require 'net/http'
require 'json'
require 'timeout'
require 'fileutils'

# 配置（可通过环境变量覆盖）
REDIS_ADDR = ENV.fetch('REDIS_ADDR', '127.0.0.1')
REDIS_PORT = ENV.fetch('REDIS_PORT', '16379').to_i
API_ADDR = ENV.fetch('API_ADDR', '127.0.0.1')
API_PORT = ENV.fetch('API_PORT', '16380').to_i
API_TOKEN = ENV.fetch('API_TOKEN', 'test-token-123')
BINARY_PATH = ENV.fetch('BINARY_PATH', File.join(File.dirname(__FILE__), '..', 'qlite-redis'))
DUMP_PATH = ENV.fetch('DUMP_PATH', File.join(File.dirname(__FILE__), '..', 'dump.rdb'))

# 颜色输出
module Colors
  GREEN = "\033[32m"
  RED = "\033[31m"
  YELLOW = "\033[33m"
  BLUE = "\033[34m"
  RESET = "\033[0m"
end

def log(message, color = Colors::RESET)
  puts "#{color}#{message}#{Colors::RESET}"
end

def log_success(message)
  log("✓ #{message}", Colors::GREEN)
end

def log_error(message)
  log("✗ #{message}", Colors::RED)
end

def log_info(message)
  log("ℹ #{message}", Colors::BLUE)
end

def log_warn(message)
  log("⚠ #{message}", Colors::YELLOW)
end

# HTTP 请求
class API
  def initialize(addr = API_ADDR, port = API_PORT, token = API_TOKEN)
    @addr = addr
    @port = port
    @token = token
  end

  def request(method, path, body: nil, token: nil)
    uri = URI("http://#{@addr}:#{@port}#{path}")
    http = Net::HTTP.new(uri.host, uri.port)
    http.read_timeout = 10

    case method.upcase
    when 'GET'
      req = Net::HTTP::Get.new(uri)
    when 'POST'
      req = Net::HTTP::Post.new(uri)
    when 'PATCH'
      req = Net::HTTP::Patch.new(uri)
    when 'DELETE'
      req = Net::HTTP::Delete.new(uri)
    else
      raise "Unknown method: #{method}"
    end

    req['Authorization'] = "Bearer #{token || @token}"
    req['Content-Type'] = 'application/json'
    req.body = body.to_json if body

    response = http.request(req)
    body = nil
    begin
      body = response.body && !response.body.empty? ? JSON.parse(response.body) : nil
    rescue JSON::ParserError
      body = response.body
    end
    { code: response.code.to_i, body: body, headers: response.to_hash }
  rescue => e
    { code: 0, error: e.message, body: nil }
  end
end

# 探测服务是否已经在运行（便于复用外部拉起的实例）
def service_running?
  uri = URI("http://#{API_ADDR}:#{API_PORT}/api/v1/health")
  Net::HTTP.get_response(uri).code == '200'
rescue StandardError
  false
end

# 服务管理
class ServiceManager
  attr_reader :pid

  def initialize(binary_path = BINARY_PATH)
    @binary_path = binary_path
    @pid = nil
  end

  def start
    log_info("启动服务: #@binary_path")
    return false unless File.exist?(@binary_path)

    env = {
      'REDIS_LISTEN_ADDR' => ":#{REDIS_PORT}",
      'CONTROL_LISTEN_ADDR' => "#{API_ADDR}:#{API_PORT}",
      'CONTROL_TOKEN' => API_TOKEN,
      'PERSISTENCE_PATH' => DUMP_PATH,
      'PERSISTENCE_INTERVAL' => '1'
    }

    @pid = spawn(env, @binary_path, out: '/dev/null', err: '/dev/null')
    Process.detach(@pid)

    log_info("等待服务启动...")
    begin
      Timeout.timeout(15) do
        loop do
          begin
            uri = URI("http://#{API_ADDR}:#{API_PORT}/api/v1/health")
            response = Net::HTTP.get_response(uri)
            if response.code == '200'
              log_success("服务已启动 (PID: #@pid)")
              return true
            end
          rescue
          end
          sleep 0.5
        end
      end
    rescue Timeout::Error
      log_error("服务启动超时")
      return false
    end

    log_error("服务启动失败")
    false
  end

  def stop
    return unless @pid

    log_info("停止服务 (PID: #@pid)")
    begin
      Process.kill('TERM', @pid)
      sleep 2
      begin
        Process.kill(0, @pid)
        Process.kill('KILL', @pid)
      rescue Errno::ESRCH
      end
    rescue Errno::ESRCH
    end
    @pid = nil
  end
end
