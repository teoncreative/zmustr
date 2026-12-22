FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
# dependencies only, so a change to the code does not build them again
RUN mkdir src && echo 'fn main() {}' > src/main.rs && touch src/lib.rs && cargo build --release
COPY src src
COPY migrations migrations
RUN touch src/main.rs src/lib.rs && cargo build --release

FROM alpine:3
RUN adduser -D -H zmustr
COPY --from=build /src/target/release/zmustr /usr/local/bin/zmustr
USER zmustr
EXPOSE 8080
ENTRYPOINT ["zmustr"]
CMD ["serve"]
