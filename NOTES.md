# Notes

Team: Abylay Khassenov (solo)

How to run my image:

```
IMAGE=ghcr.io/abylaykhassenov/cdc-lab2:75b86d4dbcdf6a794f6ec970c9e3007b832bddbb docker compose up
```

The three nodes are on localhost ports 8001, 8002 and 8003.

One design decision and why:

Every node has one send queue and one background thread for each other node. The client gets the answer at once, and the thread repeats sending until the other node answers. So a cut link to one node does not block the client or the other node.

One bug I had, how I found it, and a link to the commit that fixed it:

My tests passed on my computer, but nothing ran on GitHub and no image was published. I opened the Actions tab and saw that workflows are disabled on forks. I enabled them and pushed an empty commit to start CI: https://github.com/AbylayKhassenov/cdc-lab2/commit/75b86d4
