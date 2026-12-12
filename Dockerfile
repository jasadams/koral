# Koral as a container: one job per container, its SQL mounted at /job/job.sql and its
# checkpoints kept on the /state volume.
#
# The dependencies are built in a stage of their own (`deps`), against a stub koral
# target: they are most of the build (DataFusion alone pulls in hundreds of crates) and
# only change with Cargo.toml, Cargo.lock or the toolchain, so a change to Koral's own
# code reuses this stage and rebuilds one crate. CI carries it between runs with the
# GitHub Actions cache, and builds this stage on its own first (`target: deps` in
# .github/workflows/ci.yml), because the build stage's layers are not part of the image
# the runtime stage exports and a run that fails on Koral's own crate still then leaves
# the expensive layer cached.
FROM rust:1.98-bookworm AS deps
WORKDIR /src
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
RUN mkdir -p src \
 && echo 'fn main() {}' > src/main.rs \
 && echo '' > src/lib.rs \
 && cargo build --locked --release --bin koral

FROM deps AS build
# The stub left target/release/koral and its release fingerprints behind, and the copied
# sources' mtimes are older than the layer that built them, so cargo would treat the stub
# as current and ship it. Clean the koral package's release artifacts (--release: without
# it cargo cleans only the dev profile and removes nothing) so the real source is what
# gets built; dependency artifacts stay.
COPY src ./src
RUN cargo clean -p koral --release \
 && cargo build --locked --release --bin koral

FROM debian:bookworm-slim
COPY --from=build /src/target/release/koral /usr/local/bin/koral
VOLUME /state
ENTRYPOINT ["koral"]
CMD ["run", "/job/job.sql", "--state-dir", "/state"]
