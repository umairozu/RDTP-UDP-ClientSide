# RDTP UDP Client-Side Implementation

A Java UDP client implementation for the RDTP file-transfer project.

This work builds on the original teaching project from [Streaming University](https://github.com/streaming-university/public-teaching-rdtp), including its server, protocol model classes, Docker testbed, and traffic-control scripts.

## What I implemented

The main implementation is:

```text
FileListClient/src/client/ClientPath.java
```

The client supports two simultaneous UDP paths.

Implemented functionality includes:

- Interactive file selection with a `q` quit option
- Requests to two server endpoints simultaneously
- File-size discovery before downloading
- Chunked file transfer using the protocol's maximum data size
- Concurrent two-path downloading
- Dynamic assignment of chunks to available paths
- Per-path performance tracking
- UDP timeout handling and retransmission
- Exponential timeout backoff
- Scheduler-level chunk retry and fallback to the other path
- Smoothed RTT estimation using:
  - `RTT`
  - `SRTT`
  - `RTT_VAR`
  - `RTO`
- Karn's rule for RTT sampling
- Live progress, speed, timeout-rate, and RTT statistics
- Sequential verification of the first 16,000 bytes
- Complete-file byte-count verification
- MD5 checksum generation
- Saving the downloaded file locally

The Dockerfile was also updated to use currently available Java and Maven base images.

## Project structure

```text
FileListClient/
├── src/
│   ├── client/
│   │   └── ClientPath.java
│   └── model/
├── lib/
├── conf/
└── run.sh

FileListServer/
├── src/
├── files/
├── tc/
├── Dockerfile
├── docker_start.sh
└── docker_stop.sh
```

## Requirements

- Java 8 or newer
- Docker
- Linux is recommended for the supplied `tc` traffic-control testbed

## Start the server

From the server directory:

```bash
cd FileListServer
sudo bash docker_start.sh
```

The startup script:

1. Builds the Docker image
2. Starts the file-server container
3. Publishes UDP ports `5000` and `5001`
4. Applies delay, rate, and loss policies
5. Starts one Java server on each port

## Compile the client

From `FileListClient`:

```bash
mkdir -p bin
javac -classpath "lib/*" -d bin $(find src -name '*.java')
```

## Run the client

```bash
java -classpath "bin:lib/*" \
  client.ClientPath \
  127.0.0.1:5000 \
  127.0.0.1:5001
```

The client displays the available files and prompts for a file ID:

```text
File List:

File id  File name
1  test3.6M
2  test2
3  test1
4  test3

Enter a file ID (q to quit):
```

## Representative test result

The client successfully downloaded `test3.6M` while Docker traffic-control policies introduced delay, rate limits, and packet loss:

```text
File 1 is 3554188 bytes. Starting to download...
Planned chunks: 3555

Progress: 3555/3555 chunks done(100.00%)
3554188/3554188 bytes

Assembled parallel bytes: 3554188
First 16000 bytes match sequential download: true
Complete file assembled: true
MD5 of downloaded file: 845122b4e10b425c6de84489cfffff5e
Saved bytes: 3554188
```

The downloaded file was independently verified against the original source:

```text
845122b4e10b425c6de84489cfffff5e  original test3.6M
845122b4e10b425c6de84489cfffff5e  downloaded_test3.6M
```

## Verified test files

| File | Size | MD5 verified |
|---|---:|---|
| `test1` | 206,960 bytes | Yes |
| `test2` | 1,184,729 bytes | Yes |
| `test3.6M` | 3,554,188 bytes | Yes |
| `test3` | 26,350,456 bytes | Yes |

## Notes

The client currently expects two endpoints:

```text
server_IP1:port1 server_IP2:port2
```

The server's `tc` policies continuously change the available rate, delay, and packet-loss conditions. Therefore, download speed and timeout statistics can vary between runs.
