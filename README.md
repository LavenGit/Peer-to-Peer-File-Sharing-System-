# Peer-to-Peer File Sharing System — C++

A multithreaded peer-to-peer file-sharing system built in C++17 that allows multiple peers to discover, share, and download files directly using TCP sockets.

## Features

- Centralized tracker for peer discovery and file metadata.
- Direct peer-to-peer file transfers.
- Chunk-based transfers with 512-byte chunks.
- Parallel downloads using up to 8 worker threads.
- Rarest-first chunk scheduling.
- SHA-256 integrity verification.
- Thread synchronization using mutexes and atomic variables.
- Heartbeat monitoring and automatic peer shutdown.

## Tech Stack

C++17 | TCP/IP | POSIX Sockets | STL | Multithreading | SHA-256 | Linux | Bash

## Architecture

```text
          Centralized Tracker
           /       |       \
          /        |        \
      Peer 1 <-> Peer 2 <-> Peer 3
```

The tracker manages metadata and chunk availability, while peers exchange file contents directly.

## Project Structure

```text
├── Makefile
├── README.md
├── tracker.sh
├── peer.sh
├── Shared/
└── code/
    ├── common.hpp
    ├── tracker.cpp
    └── peer.cpp
```

## Getting Started

### Compile (Linux)

```bash
make
```

### Prepare Test Files

```bash
mkdir -p peer1/Shared peer2/Shared peer3/Shared

echo "Hello from Peer 1" > peer1/Shared/file1.txt
echo "Hello from Peer 2" > peer2/Shared/file2.txt
```

### Start the Tracker

```bash
bash tracker.sh
```

Retrieve the assigned port in another terminal:

```bash
cat port.txt
```

### Start the Peers

Run each peer in a separate terminal from the project root. Replace `PORT` with the tracker port.

**Peer 1**

```bash
cd peer1
bash ../peer.sh 127.0.0.1 PORT 120
```

**Peer 2**

```bash
cd peer2
bash ../peer.sh 127.0.0.1 PORT 120
```

**Peer 3**

```bash
cd peer3
bash ../peer.sh 127.0.0.1 PORT 120
```

## Example Output

```text
PEER 0 CONNECT: OFFERS 1
PEER 1 CONNECT: OFFERS 1
PEER 1 ACQUIRED: CHUNK 0/1 file1.txt
PEER 0 ACQUIRED: CHUNK 0/1 file2.txt
PEER 2 CONNECT: OFFERS 0
PEER 2 ACQUIRED: CHUNK 0/1 file1.txt
PEER 2 ACQUIRED: CHUNK 0/1 file2.txt
```

## Testing

Successfully tested on Linux with three concurrent peers, demonstrating peer registration, file discovery, bidirectional file exchange, and distribution to an initially empty peer.

Verify file integrity:

```bash
sha256sum peer*/Shared/*.txt
```

## Cleanup

After stopping all running programs:

```bash
make clean
rm -r peer1 peer2 peer3
```

## Author

**Laven Joshi**

Computer Science — Carleton University

[GitHub Profile](https://github.com/LavenGit)
