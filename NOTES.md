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

After a restart, the other nodes ignored everything the restarted node sent. The lab tests do not restart a node, so
they all passed. I found it with an extra test: node-b says a message, restarts, and says another one. The second
message never appeared on node-a. Each node numbers its messages, and the receiver drops numbers it has already
handled. After the restart node-b counted from 1 again, so its new messages looked like old duplicates. Now every start
of a node gets a random boot id that is sent with the messages, and a new id resets the count for that sender.

Fix: [2a45570](https://github.com/AAAAA-stack/cdc-lab2/commit/2a455706dd9195641619b105c87e2b0c80e2f9ef)

Known limit: data is only in memory, so a restarted node still loses its old messages, and it holds back new messages
that depend on them.
