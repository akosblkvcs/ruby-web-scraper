# frozen_string_literal: true

require_relative 'web_crawler'

spider = WebCrawler.new('https://quotes.toscrape.com/')
results = spider.crawl

puts results.count
