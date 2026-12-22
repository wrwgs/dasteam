# A login shell of `node` (`docker exec -it -u node <name> bash -l`) is ready for this workspace.
if [ "$(id -un)" = node ] && [ -f /work/env.sh ]; then
  . /work/env.sh
  cd /work || true
fi
