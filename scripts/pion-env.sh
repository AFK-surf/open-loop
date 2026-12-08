# Source this: pinned Pion and Invar toolchain revisions (keep synchronized with AGENTS.md).
export PION_REV=47991b90fcee067447c6a115c15d9e007bdbd326
export INVAR_REV=2cd945cfd4c8a951eccafe1a1f37641c0a59b484
export OPEN_LOOP_PION_DIR="${OPEN_LOOP_PION_DIR:-$HOME/.cache/open-loop/pion-$PION_REV}"
export OPEN_LOOP_INVAR_DIR="${OPEN_LOOP_INVAR_DIR:-$HOME/.cache/open-loop/invar-$INVAR_REV}"
export PIONC="$OPEN_LOOP_PION_DIR/out/pionc2"
export PION_QBE="$OPEN_LOOP_PION_DIR/out/qbe"
export PION_RT_LIB="$OPEN_LOOP_PION_DIR/out/libpionrt.a"
export PION_WASM_RT="$OPEN_LOOP_PION_DIR/runtime/pion_wasm_rt.mjs"
export INVAR_ROOT="$OPEN_LOOP_INVAR_DIR"
