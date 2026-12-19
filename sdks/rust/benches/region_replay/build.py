"""Build two offline Region 14 replay binaries without modifying either checkout."""
import argparse
import os
from pathlib import Path
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
APP = "f133c34a48b81c9cfe50f6ee1b1058b96b4677d3"
API = f"{APP}:rust/api-server"
SDK = "62b6ec8d0"


def archive(repo, tree, dest):
    dest.mkdir(parents=True)
    with subprocess.Popen(["git", "-C", repo, "archive", tree], stdout=subprocess.PIPE) as proc:
        subprocess.run(["tar", "-x", "-C", dest], stdin=proc.stdout, check=True)
        if proc.wait():
            raise RuntimeError(f"could not export {tree}")


def prepare(app, out, fixture, baseline=SDK, runtime_detection=False):
    def api_file(path):
        return subprocess.check_output(["git", "-C", app, "show", f"{API}/{path}"])

    archive(ROOT, baseline, out / "sdk")
    game = out / "game_module"
    driver = out / "driver"
    driver.mkdir()
    if fixture:
        # Optional original sdk-borrowed-pair fixture with its exact lock and bindings.
        shutil.copytree(fixture / "game_module/src", game / "src")
        shutil.copy(fixture / "driver/Cargo.lock", driver / "Cargo.lock")
    else:
        archive(app, f"{API}/game_module/src", game / "src")
        (driver / "Cargo.lock").write_bytes(api_file("Cargo.lock"))
    (driver / "main.rs").write_bytes(api_file("api/benches/sdk-small-gzip-native/main.rs"))
    shutil.copy(HERE / "zstd_wire.rs", driver / "zstd_wire.rs")
    shutil.copy(HERE / "check_decoder.rs", driver / "check_decoder.rs")
    shutil.copy(HERE / "heap.rs", driver / "heap.rs")
    subprocess.run(["patch", "-p1", "-i", HERE / "driver.patch"], cwd=driver, check=True)
    dep = ('spacetimedb-sdk={path="../sdk/sdks/rust",default-features=false,'
           'features=["streaming-decompression","native-small-gzip","tokio-websockets-rustls"]}')
    # Some consumers already enable this through other dependencies.
    detect = ('flate2={version="1.1.11",default-features=false,features=["runtime_detection"]}'
              if runtime_detection else "")
    (game / "Cargo.toml").write_text(
        '[package]\nname="game_module"\nversion="0.1.0"\nedition="2024"\n[dependencies]\n' + dep)
    (driver / "Cargo.toml").write_text(f"""[workspace]
[package]
name="sdk-live"
version="0.0.0"
edition="2024"
[[bin]]
name="sdk-live"
path="main.rs"
[[bin]]
name="zstd-wire"
path="zstd_wire.rs"
[[bin]]
name="check-decoder"
path="check_decoder.rs"
[features]
allocation-probe=[]
[dependencies]
{detect}
bytes="1"
brotli="9"
zstd="0.13.3"
sha2="0.10"
libc="0.2"
mimalloc-safe={{version="0.1.67",features=["v3"]}}
game_module={{path="../game_module"}}
{dep}
[profile.release]
lto=true
debug="line-tables-only"
""")
    return api_file("api/benches/sdk-live/context.rs").decode()


def build(out, context, arm, compare_simd_offsets=False, working_tree=False, allocations=False):
    sdk = out / "sdk/sdks/rust"
    if arm == "candidate" or compare_simd_offsets or working_tree:
        # Include the BSATN and envelope decoders. Use fresh mtimes so Cargo
        # also sees changes that predate the baseline build.
        for crate in ("sdks/rust", "crates/sats", "crates/bindings-macro", "crates/client-api-messages"):
            dest = out / "sdk" / crate
            shutil.rmtree(dest / "src")
            shutil.copytree(ROOT / crate / "src", dest / "src", copy_function=shutil.copy)
            shutil.copy(ROOT / crate / "Cargo.toml", dest / "Cargo.toml")
    # Private hooks in the scratch SDK only. Match the native connection decoder
    # (including initial list blocking) and the three parse_loop arms in the trace.
    with (sdk / "src/db_connection.rs").open("a") as f:
        f.write(context)
        f.write("""
impl<M: SpacetimeModule> DbContextImpl<M> {
    pub fn replay_transaction(&self, update: M::DbUpdate) {
        self.process_message(ParsedMessage::TransactionUpdate(update)).unwrap();
    }

    pub fn replay_message(&self, msg: ws::v2::ServerMessage) {
        use ws::v2::ServerMessage::*;
        self.process_message(match msg {
            TransactionUpdate(t) => ParsedMessage::TransactionUpdate(M::DbUpdate::parse_update(t).unwrap()),
            SubscribeApplied(s) => ParsedMessage::SubscribeApplied {
                query_set_id: s.query_set_id,
                initial_update: crate::streaming_decompression::parse_initial(s.rows, M::DbUpdate::parse_initial_rows).unwrap(),
            },
            InitialConnection(c) => ParsedMessage::IdentityToken(c.identity, c.token, c.connection_id),
            _ => panic!("unexpected message kind")
        }).unwrap();
    }
}
""")
    lib = sdk / "src/lib.rs"
    if "struct ConnectionDecoder" in (sdk / "src/compression.rs").read_text():
        replay = """#[derive(Default)]
        pub struct ReplayDecoder(crate::compression::ConnectionDecoder);
        impl ReplayDecoder {
            pub fn decode(&mut self, bytes: &bytes::Bytes) -> Result<ServerMessage, String> {
                self.0.decode(bytes).map_err(|e| e.to_string())
            }
        }
        """
    else:
        replay = """#[derive(Default)]
        pub struct ReplayDecoder(crate::native_small_gzip::SmallGzip);
        impl ReplayDecoder {
            pub fn decode(&mut self, bytes: &[u8]) -> Result<ServerMessage, String> {
                self.0.try_decode(bytes).unwrap_or_else(|| crate::websocket::WsConnection::parse_response(bytes))
                    .map_err(|e| e.to_string())
            }
        }
        """
    # Keep hashing the complete owned envelope in check mode only. Callbacks
    # must come from the same decoder and generated parser as the timed pass.
    apply = "ctx.replay_message(self.decode(wire).unwrap());"
    queued = "(false, self.decode(wire).unwrap())"
    if "fn decode_with<" in (sdk / "src/compression.rs").read_text():
        queued = """
        use crate::compression::Incoming;
        use crate::spacetime_module::DbUpdate as _;
        let msg = self.0.decode_with(wire, M::DbUpdate::try_parse_transaction).unwrap();
        (matches!(msg, Incoming::Transaction(_)), msg)
        """
        apply = """
        use crate::compression::Incoming;
        use crate::spacetime_module::DbUpdate as _;
        match self.0.decode_with(wire, M::DbUpdate::try_parse_transaction).unwrap() {
            Incoming::Transaction(update) => ctx.replay_transaction(update),
            Incoming::Message(message) => ctx.replay_message(message),
        }
        """
    replay += f"""
    impl ReplayDecoder {{
        pub fn queued<M: crate::spacetime_module::SpacetimeModule>(
            &mut self, wire: &bytes::Bytes
        ) -> (bool, impl Sized + use<M>) {{ {queued} }}

        pub fn apply<M: crate::spacetime_module::SpacetimeModule>(
            &mut self, wire: &bytes::Bytes, ctx: &crate::db_connection::DbContextImpl<M>
        ) {{ {apply} }}
    }}
    """
    lib.write_text(lib.read_text().replace("pub fn buffered(", replay + "pub fn buffered("))
    target = out / "target"
    features = (["--features", "simd-row-offsets"]
                if compare_simd_offsets and arm == "candidate" else [])
    if allocations:
        features.extend(["--features", "allocation-probe"])
    subprocess.run(["cargo", "build", "--release", "--offline", *features, "--target-dir", target,
                    "--manifest-path", out / "driver/Cargo.toml"], cwd=ROOT, check=True)
    shutil.copy(target / "release/sdk-live", out / arm)
    shutil.copy(out / "driver/Cargo.lock", out / f"{arm}.lock")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("app", type=Path, help="crafting-list repository")
    parser.add_argument("out", type=Path, help="new directory outside both repositories")
    parser.add_argument("--fixture", type=Path, help="cached sdk-borrowed-pair ab directory")
    parser.add_argument("--baseline", default=SDK, help="SDK git revision to compare with the working tree")
    parser.add_argument("--runtime-detection", action="store_true",
                        help="force flate2 runtime detection on both arms as in the downstream application")
    compare = parser.add_mutually_exclusive_group()
    compare.add_argument("--compare-simd-offsets", action="store_true",
                         help="use working tree sources for both builds and enable simd-row-offsets only on candidate")
    compare.add_argument("--compare-dispatch", type=Path, nargs=2, metavar=("BEFORE", "AFTER"),
                         help="use the working tree SDK and replace only update dispatch from two generated mod.rs files")
    compare.add_argument("--compare-sdk-dispatch", type=Path, nargs=2, metavar=("BEFORE", "AFTER"),
                         help="compare the baseline SDK and dispatch against the working tree SDK and new dispatch")
    parser.add_argument("--update-brotli", action="store_true",
                         help="use the workspace Brotli versions for both builds instead of the fixture versions")
    parser.add_argument("--allocations", action="store_true",
                        help="build instrumented binaries for counts and queue modes; do not time these")
    args = parser.parse_args()
    os.umask(0o077)
    out = args.out.resolve()
    out.mkdir()
    context = prepare(args.app.resolve(), out, args.fixture, args.baseline, args.runtime_detection)
    if args.update_brotli:
        import tomllib
        packages = tomllib.loads((ROOT / "Cargo.lock").read_text())["package"]
        for crate in ("brotli", "brotli-decompressor"):
            version, = (p["version"] for p in packages if p["name"] == crate)
            # The downstream lock also contains Brotli 8 and its decoder.
            package = f"{crate}@{version.split('.')[0]}"
            subprocess.run(["cargo", "update", "--offline", "-p", package, "--precise", version],
                           cwd=out / "driver", check=True)
    if args.compare_simd_offsets:
        # Declaring the feature on the driver also pins the optional dependency
        # in the saved lockfiles, even for the build with SIMD disabled.
        manifest = out / "driver/Cargo.toml"
        manifest.write_text(manifest.read_text().replace(
            "[features]", '[features]\nsimd-row-offsets=["spacetimedb-sdk/simd-row-offsets"]'))
    generated = args.compare_dispatch or args.compare_sdk_dispatch
    if generated:
        bindings = out / "game_module/src/module_bindings/mod.rs"
        start = "pub struct DbUpdate {"
        end = "pub struct RemoteModule;"
        prefix, rest = bindings.read_text().split(start)
        _, suffix = rest.split(end)
    for i, arm in enumerate(("base", "candidate")):
        if generated:
            _, rest = generated[i].read_text().split(start)
            dispatch, _ = rest.split(end)
            bindings.write_text(prefix + start + dispatch + end + suffix)
        build(out, context, arm, args.compare_simd_offsets, working_tree=bool(args.compare_dispatch),
              allocations=args.allocations)
