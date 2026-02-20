# frozen_string_literal: true

require 'async'
require 'async/barrier'
require 'async/http'
require 'async/semaphore'
require 'nokogiri'

# Reactor / event loop
# - Sync { ... } runs inside an Async reactor (event loop).
# - One OS thread runs the reactor; it schedules many Fibers (tasks).
# - Tasks yield when waiting on non-blocking I/O (HTTP read/write), letting other tasks run.
# - CPU heavy work (example: large Nokogiri parse) still blocks the reactor thread.
#
# Tasks and wait
# - barrier.async { ... } spawns a new Async task (Fiber) tracked by the barrier.
# - wait is await: it suspends the current task cooperatively (does not block the OS thread).
#
# Barrier (structured concurrency)
# - Barrier is a task group and lifecycle boundary.
# - barrier.async: spawn child tasks into the group.
# - barrier.wait: join point, returns only when all tasks in the group have finished.
# - barrier.stop: cancel outstanding tasks, important in ensure so work does not outlive crawl().
# - In this crawler, fetch() recursively spawns tasks, so barrier.wait prevents crawl() from
#   returning early.
#
# Semaphore (bounded concurrency)
# - Limits how many downloads run at the same time.
# - semaphore.async { read_response(path) } acquires a permit, runs, then releases the permit.
# - The surrounding task does .wait to await the download, but other tasks keep running.
# - parent: @barrier means semaphore spawned tasks are also barrier children (wait/stop applies to
#   them).
#
# Task topology
# For each discovered path, one barrier task is created that does:
# 1. Dedup
#    - normalize path
#    - skip if already in @discovered
# 2. Download (bounded by semaphore)
#    - start semaphore task (acquire permit)
#    - read_response(path)
#    - wait for download to finish
#    - release permit
# 3. Store
#    - @results[path] = html
# 4. Parse
#    - extract same host links from html
# 5. Expand
#    - for each discovered link, spawn another barrier task by calling fetch(link)

# Web crawler that uses Async for concurrency and Nokogiri for HTML parsing.
class WebCrawler
  attr_reader :results

  def initialize(seed_url, download_concurrency: 4)
    @seed      = Async::HTTP::Endpoint.parse(seed_url)
    @client    = Async::HTTP::Client.new(@seed)
    @barrier   = Async::Barrier.new
    @semaphore = Async::Semaphore.new(download_concurrency, parent: @barrier)

    @results = {}
    @discovered = Set.new
  end

  def crawl
    Sync do
      fetch(@seed.path)

      @barrier.wait
      @results
    end
  ensure
    @barrier.stop
    @client.close
  end

  private

  def fetch(raw_path)
    @barrier.async do
      path = dedup_path(raw_path)
      next unless path

      html = @semaphore.async { read_response(path) }.wait

      @results[path] = html.length

      scrape_links(html, path).each { |link| fetch(link) }
    rescue SocketError, IOError, Errno::ECONNRESET, Errno::EPIPE, URI::InvalidURIError => e
      warn "Failed to fetch #{raw_path.inspect}: #{e.class}: #{e.message}"
    end
  end

  def dedup_path(raw_path)
    path = normalize(raw_path)
    return nil unless @discovered.add?(path)

    path
  end

  def read_response(path)
    response = @client.get(path, { 'User-Agent' => 'SpiderBot' })
    response.read
  ensure
    response&.close
  end

  def normalize(raw_path)
    uri = URI(raw_path.to_s)
    uri.fragment = nil

    path = uri.path
    path = '/' if path.nil? || path.empty?

    uri.query ? "#{path}?#{uri.query}" : path
  rescue URI::InvalidURIError
    '/'
  end

  def scrape_links(html, current_path)
    return [] if html.to_s.strip.empty?

    Nokogiri::HTML(html).css('a[href]').filter_map do |a|
      request_uri_from_href(a['href'], current_path)
    end
  end

  def request_uri_from_href(href, current_path)
    href = href.to_s.strip
    return if href.empty? || href.start_with?('#')

    base = @seed.url.merge(current_path)
    uri  = base.merge(href)
    uri.fragment = nil

    uri.host == @seed.url.host ? uri.request_uri : nil
  rescue URI::InvalidURIError
    nil
  end
end
