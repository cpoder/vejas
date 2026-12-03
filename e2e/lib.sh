# What the e2e scripts share. A script sources it from the repository's root,
# after its `cd`:
#   . e2e/lib.sh
# It defines functions and starts nothing.

# ports_free PORT...: succeeds when nothing answers on any of these ports on
# 127.0.0.1, and names on stderr each port that answers. A script that binds a
# fixed port calls it before it starts anything, and stops when it fails:
#   ports_free 4270 8740 || exit 1
# On a taken port the script's own server cannot bind, and the script would
# talk to whatever listens there, a demo on the same machine for one.
ports_free() {
  local port taken=()
  for port in "$@"; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then taken+=("$port"); fi
  done
  if [ ${#taken[@]} -eq 0 ]; then return 0; fi
  for port in "${taken[@]}"; do
    echo "port $port is already taken on 127.0.0.1: $(basename "$0") binds it, so it stops before it talks to whatever listens there" >&2
  done
  return 1
}
