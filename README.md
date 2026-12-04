# COMP 3203: Peer-to-Peer File Distribution
## AUTHOR: OLU OGUNMERU
## STUDENT NUMBER: 101229829

## Description

This program distributes files between peers over UDP using a central tracker. The tracker keeps track of connected peers, available files, and which peers own each file chunk. Peers announce the files in their `Shared` directory, request missing chunks from other peers, and write received chunks to disk. Files are transferred in 512-byte chunks.

Each peer remains active for at least the specified minimum alive time (in seconds) before disconnecting.

## Files Included

| File | Description |
|------|-------------|
| `Tracker.java` | Runs the tracker, registers peers, tracks file chunks, and notifies peers about available chunks. |
| `PeerLogic.java` | Runs a peer, communicates with the tracker, requests and sends chunks, and handles disconnection. |
| `PeerID.java` | Stores a peer's ID, IP address, and port. |
| `Peers.java` | Stores connected peers and provides lookup and removal methods. |
| `File.java` | Stores file information and tracks the peers that own each chunk. |
| `DownloadFile.java` | Writes received chunks to the appropriate positions in a file. |
| `Makefile` | Build instructions for compiling the Java files. |
| `peer.sh` | Shell script that runs a peer with the supplied arguments. |
| `tracker.sh` | Shell script that runs the tracker. |
| `README.md` | This file. |

## Compile Instructions

- Requires a Java Development Kit (`javac` and `java`) and `make`.
- Requires Java and Javac version 25.0.4.1 or later. Check your version with `java -version` and `javac -version`. If you have an earlier version, update your Java installation.
- From the project directory, run:

```
make
```

This compiles the Java files and creates `.class` files in the `code` directory. To remove the compiled files:

```
make clean
```

## Run Instructions
> **IMPORTANT:** Run the commands from the project directory. Each peer needs a `Shared` directory in its working directory for files it offers or downloads. The tracker uses UDP port `5000` and writes this port to `port.txt`.

Start the tracker first:

```
./tracker.sh
```
Or run the script with `sh`:

```
sh tracker.sh
```

In another terminal, start a peer using the provided script:

```
./peer.sh <IP> <PORT> <MIN_ALIVE_TIME>
```

Or run the script with `sh`:

```
sh peer.sh <IP> <PORT> <MIN_ALIVE_TIME>
```

### Peer Arguments

| Argument | Meaning |
|----------|---------|
| `IP` | IP address of the tracker. |
| `PORT` | UDP port of the tracker (`5000` in this program). |
| `MIN_ALIVE_TIME` | Minimum time, in seconds, that the peer should remain active. |

### Example

Start the tracker:

```
./tracker.sh

OR

sh tracker.sh
```

Then connect a peer to a tracker on the same computer for a minimum of 30 seconds:

```
./peer.sh 127.0.0.1 5000 30

OR

sh peer.sh 127.0.0.1 5000 30
```

For a tracker on another computer, replace `127.0.0.1` with the tracker's reachable IP address.
