# Trellis

Reactive values with no GPUI in them, and an adapter that lets GPUI views read them.

- [`crates/trellis`](crates/trellis/README.md): the values. A daemon can use it.
- [`crates/trellis-gpui`](crates/trellis-gpui/src/lib.rs): the adapter.

The design is still in the Clackatoo suite, in `experiments/trellis/TRELLIS.md`.

```sh
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```
