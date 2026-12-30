# Notes

Group: IT-2407

Student: Alim Bissengali (solo)

**How to run my image:** use the full SHA of a commit on `main` whose CI run passed.

```bash
IMAGE=ghcr.io/aaaaa-stack/cdc-lab2:<full commit SHA> docker compose up
curl -X POST localhost:8001/say -d '{"text": "hi"}'
curl localhost:8002/log
```

**One design decision and why:** all traffic between two nodes (chat, writes, transfers, markers) uses one outbox
per peer, with sequence numbers and one sender thread (`network.py`). A message stays in the outbox until the peer
confirms it, and the receiver ignores numbers it has already handled, so a partition only delays messages and a
retry is never counted twice. It also keeps messages in order, which the Chandy-Lamport snapshot needs: a marker
must not overtake money sent before it. The price is that one unconfirmed batch blocks everything behind it.

**One bug I had, how I found it, and a link to the commit that fixed it:**
