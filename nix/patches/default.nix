# Nixpkgs builds the server from the release root and ML from machine-learning/.
# Keep both queues on the same release; never substitute the development tree.
{
  server = [
    ./server/immich-trusted-local-provision-token.patch
    ./server/immich-av1-10bit-playback.patch
    ./server/immich-video-offload.patch
  ];
  machine-learning = [./machine-learning/immich-arc.patch];
}
