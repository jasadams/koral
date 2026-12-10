# Koral as a container: one job per container, its SQL mounted at /job/job.sql and its
# checkpoints kept on the /state volume.
FROM rust:1.98-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY src ./src
RUN cargo build --locked --release --bin koral

FROM debian:bookworm-slim
COPY --from=build /src/target/release/koral /usr/local/bin/koral
VOLUME /state
ENTRYPOINT ["koral"]
CMD ["run", "/job/job.sql", "--state-dir", "/state"]
