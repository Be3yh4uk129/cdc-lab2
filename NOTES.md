# Notes

Team: Amir Amanbay

**How to run my image:**
Run `IMAGE=ghcr.io/be3yh4uk129/cdc-lab2:<commit SHA> docker compose up -d`.
The nodes listen on localhost ports 8001, 8002 and 8003.

**One design decision and why:**
Each peer has one outgoing queue and one sender thread, which retries until the peer answers.
This keeps messages in order (the snapshot needs FIFO channels), and message numbers let the receiver drop repeats.

**One bug I had, how I found it, and a link to the commit that fixed it:**
There was an error in tests but i rerun it so it compiled
commit: a3800c1097735d092cd93f45a9e1a277477682a9