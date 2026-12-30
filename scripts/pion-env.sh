# Source this: pinned Pion and Invar toolchain revisions (keep synchronized with AGENTS.md).
export PION_REV=abc8f487b9f48c2c586b84617dd50d26076ce5fc
export INVAR_REV=fed52ca71b75a0517ee6cfa8ded369519061242b
export OPEN_LOOP_PION_DIR="${OPEN_LOOP_PION_DIR:-$HOME/.cache/open-loop/pion-$PION_REV}"
export OPEN_LOOP_INVAR_DIR="${OPEN_LOOP_INVAR_DIR:-$HOME/.cache/open-loop/invar-$INVAR_REV}"
export PIONC="$OPEN_LOOP_PION_DIR/out/pionc2"
export PION_QBE="$OPEN_LOOP_PION_DIR/out/qbe"
export PION_RT_LIB="$OPEN_LOOP_PION_DIR/out/libpionrt.a"
export PION_WASM_RT="$OPEN_LOOP_PION_DIR/runtime/pion_wasm_rt.mjs"
export INVAR_ROOT="$OPEN_LOOP_INVAR_DIR"
