FROM ruby:4.0.9
WORKDIR /app
COPY kyber-rails.gemspec ./
COPY lib ./lib
WORKDIR /app/example
COPY example/Gemfile* ./
RUN bundle install
COPY example/config.ru ./
COPY example/app ./app
COPY example/public ./public
COPY example/db/setup.sql ./db/setup.sql
RUN mkdir tmp log && chown nobody tmp log
USER nobody
CMD ["bundle", "exec", "puma", "-b", "tcp://0.0.0.0:3000", "config.ru"]
