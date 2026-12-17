package client;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Scanner;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

import java.util.concurrent.CompletionService;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;

import model.FileDescriptor;
import model.FileDataResponseType;
import model.FileListResponseType;
import model.FileSizeResponseType;
import model.RequestType;
import model.ResponseType;

/**
 * Small first-step client: request and print the server's file list over one
 * UDP path. Reliability and two-path scheduling are added in later steps.
 */
public final class SinglePathClient implements AutoCloseable {

    private static final int MAX_ATTEMPTS = 3;
    private static final int MAX_CHUNK_RETRIES = 2;
    private static final int INITIAL_TIMEOUT = 5000;
    private static final int MIN_TIMEOUT = 1000;
    private static final int MAX_TIMEOUT = 5000;
    private static final int CHUNK_SIZE = ResponseType.MAX_DATA_SIZE;
    private static final int PROGRESS_INTERVAL = 500;
    private static final int VERIFY_BYTES = 16000;
    private static final int MAX_CHUNK_REQUEUES = 2;
    private static final double ALPHA = 1.0 / 8.0;
    private static final double BETA = 1.0 / 4.0;
    private boolean hasRttEstimate = false;
    private double RTT;       // Latest valid RTT sample
    private double SRTT;     // Smoothed Round-Trip Time
    private double RTT_VAR;  // Round-Trip Time Variation
    private double RTO;      // Retransmission Timeout
    private long totalSendAttempts = 0;
    private long timeoutCount = 0;

    private static final class ChunkResult {
        private final long start;
        private final long end;
        private final byte[] data;
        private final double elapsedMillis;

        private ChunkResult(long start, long end, byte[] data, double elapsedMillis) {
            this.start = start;
            this.end = end;
            this.data = data;
            this.elapsedMillis = elapsedMillis;
        }
    }

    private static final class ByteRange {
        private final long start;
        private final long end;

        private ByteRange(long start, long end) {
            this.start = start;
            this.end = end;
        }
    }

    private static final class ChunkFailureException
            extends IOException {

        private final ByteRange range;

        private ChunkFailureException(
                ByteRange range,
                IOException cause) {

            super(
                    "Both paths failed for range "
                            + range.start + "-" + range.end,
                    cause);

            this.range = range;
        }
    }

    private static final class PathChunkResult {
        private final int pathIndex;
        private final ChunkResult chunk;

        private PathChunkResult(int pathIndex, ChunkResult chunk) {
            this.pathIndex = pathIndex;
            this.chunk = chunk;
        }
    }

    private final InetAddress serverAddress;
    private final int serverPort;
    private final DatagramSocket socket;


    public SinglePathClient(String host, int port) throws IOException {
        serverAddress = InetAddress.getByName(host);
        serverPort = port;
        socket = new DatagramSocket();
        socket.setSoTimeout(INITIAL_TIMEOUT);
    }

    private int getReceiveTimeout() {
        if (!hasRttEstimate) {
            return INITIAL_TIMEOUT;
        }

        long roundedTimeout = (long) Math.ceil(RTO);

        long boundedTimeout = Math.max(
                MIN_TIMEOUT,
                Math.min(MAX_TIMEOUT, roundedTimeout));

        return (int) boundedTimeout;
    }

    private void recordRttSample(double sampleMillis) {
        RTT = sampleMillis;

        if (!hasRttEstimate) {
            // First clean RTT sample.
            SRTT = sampleMillis;
            RTT_VAR = sampleMillis / 2.0;
            RTO = SRTT + 4.0 * RTT_VAR;

            hasRttEstimate = true;

            /*
            System.out.printf(
                    "Initial SRTT: %.3f ms%n"
                            + "Initial RTT_VAR: %.3f ms%n"
                            + "Initial RTO: %.3f ms%n",
                    SRTT,
                    RTT_VAR,
                    RTO);
            */
            return;
        }

        // Calculate variation using the old SRTT before updating it.
        double difference = Math.abs(SRTT - sampleMillis);

        RTT_VAR = (1.0 - BETA) * RTT_VAR
                + BETA * difference;

        SRTT = (1.0 - ALPHA) * SRTT
                + ALPHA * sampleMillis;

        RTO = SRTT + 4.0 * RTT_VAR;

        /*
        System.out.printf(
                "Updated SRTT: %.3f ms%n"
                        + "Updated RTT_VAR: %.3f ms%n"
                        + "Updated RTO: %.3f ms%n",
                SRTT,
                RTT_VAR,
                RTO);
        */
    }

    private void resetTransferStats() {
        totalSendAttempts = 0;
        timeoutCount = 0;
    }

    private double getObservedLossRate() {
        if (totalSendAttempts == 0) {
            return 0.0;
        }

        return timeoutCount * 100.0 / totalSendAttempts;
    }

    private byte[] exchange(RequestType request) throws IOException {
        byte[] requestBytes = request.toByteArray();
        DatagramPacket outgoing = new DatagramPacket(
                requestBytes, requestBytes.length, serverAddress, serverPort);
        SocketTimeoutException lastTimeout = null;
        boolean wasRetransmitted = false;

        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            long attemptStart = System.nanoTime();
            int receiveTimeout = getReceiveTimeout();
            socket.setSoTimeout(receiveTimeout);
            /*
            System.out.printf("Sending attempt %d/%d (timeout: %d ms)%n",
                    attempt, MAX_ATTEMPTS, receiveTimeout);
            */
            socket.send(outgoing);
            totalSendAttempts++;

            byte[] responseBuffer = new byte[ResponseType.MAX_RESPONSE_SIZE];
            DatagramPacket incoming = new DatagramPacket(
                    responseBuffer, responseBuffer.length);
            try {
                socket.receive(incoming);

                long elapsedNanos = System.nanoTime() - attemptStart;

                // Apply Karn's rule: measure only a first-attempt response.
                if (!wasRetransmitted) {
                    double rttMillis = elapsedNanos / 1_000_000.0;
                    recordRttSample(rttMillis);
                } else {
                    /*
                    System.out.println(
                            "Response arrived after retransmission; "
                                    + "RTT sample skipped (Karn's rule).");
                    */
                }

                // System.out.println("Response received on attempt " + attempt);

                // Do not pass unused zero-padding to the response parser.
                return Arrays.copyOf(incoming.getData(), incoming.getLength());
            } catch (SocketTimeoutException timeout) {
                lastTimeout = timeout;
                wasRetransmitted = true;
                timeoutCount++;

                // System.out.println("Timeout on attempt " + attempt);

                if (hasRttEstimate) {
                    RTO = Math.min(MAX_TIMEOUT, RTO * 2.0);
                    // System.out.printf("RTO backed off to %.3f ms%n", RTO);
                }
            }
        }

        throw new IOException("No response after " + MAX_ATTEMPTS
                + " attempts", lastTimeout);
    }

    public FileDescriptor[] getFileList() throws IOException {
        RequestType request = new RequestType(
                RequestType.REQUEST_TYPES.GET_FILE_LIST, 0, 0, 0, null);
        FileListResponseType response = new FileListResponseType(exchange(request));
        return response.getFileDescriptors();
    }

    public long getFileSize(int fileId) throws IOException {
        RequestType request = new RequestType(
                RequestType.REQUEST_TYPES.GET_FILE_SIZE, fileId, 0, 0, null);
        FileSizeResponseType response =
                new FileSizeResponseType(exchange(request));
        return response.getFileSize();
    }

    public FileDataResponseType getFileData(int fileId, long start, long end)
            throws IOException {
        RequestType request = new RequestType(
                RequestType.REQUEST_TYPES.GET_FILE_DATA,
                fileId,
                start,
                end,
                null);
        return new FileDataResponseType(exchange(request));
    }



    public byte[] downloadRange(int fileId, long start, long end)
            throws IOException {
        if (start < 1 || end < start) {
            throw new IllegalArgumentException("Invalid byte range");
        }

        long requestedLength = end - start + 1;
        if (requestedLength > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Requested range is too large");
        }

        byte[] result = new byte[(int) requestedLength];
        long nextByte = start;
        int resultIndex = 0;

        while (nextByte <= end) {
            long chunkEnd = Math.min(
                    nextByte + ResponseType.MAX_DATA_SIZE - 1, end);
            FileDataResponseType response =
                    getFileData(fileId, nextByte, chunkEnd);

            if (response.getResponseType()
                    != ResponseType.RESPONSE_TYPES.GET_FILE_DATA_SUCCESS
                    || response.getData() == null) {
                throw new IOException("Data request failed. Response type: "
                        + response.getResponseType());
            }

            byte[] chunk = response.getData();
            int expectedLength = (int) (chunkEnd - nextByte + 1);
            if (response.getStart_byte() != nextByte
                    || response.getEnd_byte() != chunkEnd
                    || chunk.length != expectedLength) {
                throw new IOException("Server returned an unexpected range");
            }

            System.arraycopy(chunk, 0, result, resultIndex, chunk.length);
            resultIndex += chunk.length;
            nextByte = chunkEnd + 1;
        }

        return result;
    }


    @Override
    public void close() {
        socket.close();
    }


    private static ChunkResult requestCheckedChunk(
            String label,
            SinglePathClient client,
            int fileId,
            long start,
            long end) throws IOException {

        long requestStart = System.nanoTime();
        FileDataResponseType response =
                client.getFileData(fileId, start, end);
        double elapsedMillis = (System.nanoTime() - requestStart) / 1_000_000.0;

        if (response.getResponseType()
                != ResponseType.RESPONSE_TYPES.GET_FILE_DATA_SUCCESS
                || response.getData() == null) {
            throw new IOException(label + " data request failed");
        }

        byte[] data = response.getData();
        int expectedLength = (int) (end - start + 1);

        if (response.getStart_byte() != start
                || response.getEnd_byte() != end
                || data.length != expectedLength) {
            throw new IOException(label + " returned an unexpected range");
        }

        /* 
        System.out.println(label
                + " returned bytes " + start + "-" + end
                + " (" + data.length + " bytes)");
        */

        return new ChunkResult(start, end, data, elapsedMillis);
    }

    private static void copyChunk(
            byte[] destination,
            ChunkResult chunk,
            long overallStart) {
        int destinationIndex =
                (int) (chunk.start - overallStart);

        System.arraycopy(
                chunk.data,
                0,
                destination,
                destinationIndex,
                chunk.data.length);
    }

    private static List<ByteRange> buildRanges(long fileSize) {
        if (fileSize < 1) {
            throw new IllegalArgumentException("File must not be empty");
        }

        List<ByteRange> ranges = new ArrayList<>();

        for (long start = 1; start <= fileSize;) {
            long remaining = fileSize - start + 1;
            long chunkLength = Math.min(CHUNK_SIZE, remaining);
            long end = start + chunkLength - 1;

            ranges.add(new ByteRange(start, end));
            start = end + 1;
        }

        return ranges;
    }


    private static ChunkResult requestChunkWithRetries(
            String label,
            SinglePathClient client,
            int fileId,
            ByteRange range) throws IOException {

        IOException lastError = null;

        for (int attempt = 1;
                attempt <= MAX_CHUNK_RETRIES;
                attempt++) {
            try {
                return requestCheckedChunk(
                        label,
                        client,
                        fileId,
                        range.start,
                        range.end);

            } catch (IOException error) {
                lastError = error;

                if (attempt < MAX_CHUNK_RETRIES) {
                    System.out.printf(
                            "Retrying range %d-%d on %s "
                                    + "(scheduler retry %d/%d)%n",
                            range.start,
                            range.end,
                            label,
                            attempt,
                            MAX_CHUNK_RETRIES);
                }
            }
        }

        throw new IOException(
                "Chunk failed after scheduler retries on "
                        + label + ": "
                        + range.start + "-" + range.end,
                lastError);
    }


    private static void submitChunk(
            CompletionService<PathChunkResult> completionService,
            int primaryPathIndex,
            String primaryLabel,
            SinglePathClient primaryClient,
            int fileId,
            int fallbackPathIndex,
            String fallbackLabel,
            SinglePathClient fallbackClient,
            ByteRange range) {

        completionService.submit(() -> {
            try {
                ChunkResult chunk =
                        requestChunkWithRetries(
                                primaryLabel,
                                primaryClient,
                                fileId,
                                range);

                return new PathChunkResult(
                        primaryPathIndex,
                        chunk);

            } catch (IOException primaryError) {
                System.out.printf(
                        "Primary path failed for range %d-%d; "
                                + "switching to %s%n",
                        range.start,
                        range.end,
                        fallbackLabel);

                try {
                    ChunkResult fallbackChunk =
                        requestChunkWithRetries(
                                fallbackLabel,
                                fallbackClient,
                                fileId,
                                range);

                    return new PathChunkResult(
                            fallbackPathIndex,
                            fallbackChunk);

                } catch (IOException fallbackError) {
                    fallbackError.addSuppressed(primaryError);
                    throw new ChunkFailureException(
                            range,
                            fallbackError);
                }
            }
        });
    }

    private static String md5Hex(byte[] data)
            throws NoSuchAlgorithmException {

        MessageDigest md = MessageDigest.getInstance("MD5");

        byte[] hash = md.digest(data);
        StringBuilder result = new StringBuilder();

        for (byte value : hash) {
            result.append(
                    String.format("%02x", value & 0xFF));
        }

        return result.toString();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2
                || !args[0].contains(":")
                || !args[1].contains(":")) {
            throw new IllegalArgumentException(
                    "Usage: client.SinglePathClient "
                            + "server_IP1:port1 server_IP2:port2");
        }

        String[] address1 = args[0].split(":", 2);
        String[] address2 = args[1].split(":", 2);

        String host1 = address1[0];
        int port1 = Integer.parseInt(address1[1]);
        String host2 = address2[0];
        int port2 = Integer.parseInt(address2[1]);

        try (SinglePathClient path5000 = new SinglePathClient(host1, port1);
             SinglePathClient path5001 = new SinglePathClient(host2, port2)) {

            Scanner scanner = new Scanner(System.in);

            FileDescriptor[] filesFromPath5000 = path5000.getFileList();
            FileDescriptor[] filesFromPath5001 = path5001.getFileList();

            while (true) {
                System.out.println("File List:" + "\n");

                System.out.println("File id" + "  " + "File name");
                for (FileDescriptor file : filesFromPath5000) {
                    System.out.println(
                            file.getFile_id()
                                    + "  "
                                    + file.getFile_name());
                }
                System.out.println("\n");

                FileDescriptor selectedFile = null;

                int fileId = -1;
                while (selectedFile == null) {
                    System.out.print(
                            "Enter a file ID (q to quit): ");

                    String input = scanner.next();

                    if (input.equalsIgnoreCase("q")) {
                        System.out.println("Exiting client.");
                        return;
                    }

                    try {
                        fileId = Integer.parseInt(input);
                    } catch (NumberFormatException error) {
                        System.out.println(
                                "Please enter a numeric file ID.");
                        continue;
                    }

                    for (FileDescriptor file : filesFromPath5000) {
                        if (file.getFile_id() == fileId) {
                            selectedFile = file;
                            break;
                        }
                    }

                    if (selectedFile == null) {
                        System.out.println(
                                "Invalid file ID. Please try again.");
                    }
                }

                System.out.println(
                        "File " + fileId
                                + " has been selected. Getting the size information...");

                long fileSize =
                        path5000.getFileSize(fileId);

                System.out.println(
                        "File " + fileId
                                + " is " + fileSize
                                + " bytes. Starting to download...");

                path5000.resetTransferStats();
                path5001.resetTransferStats();

                List<ByteRange> plannedRanges = buildRanges(fileSize);

                int chunksToDownload = plannedRanges.size();


            System.out.println("Planned chunks: " + plannedRanges.size());
            System.out.println(
                    "First chunk: "
                            + plannedRanges.get(0).start
                            + "-"
                            + plannedRanges.get(0).end);
            System.out.println(
                    "Last chunk: "
                            + plannedRanges.get(plannedRanges.size() - 1).start
                            + "-"
                            + plannedRanges.get(plannedRanges.size() - 1).end);

            if (chunksToDownload < 2) {
                throw new IllegalArgumentException(
                        "This two-path download needs at least two chunks");
            }

                ExecutorService executor = Executors.newFixedThreadPool(2);
                try {

                ByteRange firstRange = plannedRanges.get(0);
                ByteRange lastTestRange = plannedRanges.get(chunksToDownload - 1);

                long assembledStart = firstRange.start;
                long assembledEnd = lastTestRange.end;

                byte[] assembledData = new byte[(int) (assembledEnd - assembledStart + 1)];

                CompletionService<PathChunkResult> completionService =
                        new ExecutorCompletionService<>(executor);

                int nextRangeIndex = 0;
                int completedChunks = 0;
                long completedBytes = 0;

                double path5000TotalMillis = 0.0;
                double path5001TotalMillis = 0.0;
                long path5000Bytes = 0;
                long path5001Bytes = 0;

                int path5000ChunkCount = 0;
                int path5001ChunkCount = 0;

                Map<Long, Integer> failedChunkAttempts =
                        new HashMap<>();

                long concurrentStart = System.nanoTime();

                submitChunk(
                        completionService,
                        0,
                        "Path " + host1 + ":" + port1,
                        path5000,
                        fileId,
                        1,
                        "Path " + host2 + ":" + port2,
                        path5001,
                        plannedRanges.get(nextRangeIndex++));

                submitChunk(
                        completionService,
                        1,
                        "Path " + host2 + ":" + port2,
                        path5001,
                        fileId,
                        0,
                        "Path " + host1 + ":" + port1,
                        path5000,
                        plannedRanges.get(nextRangeIndex++));

                while (completedChunks < chunksToDownload) {
                    Future<PathChunkResult> completedTask =
                            completionService.take();

                    PathChunkResult completed;

                    try {
                        completed = completedTask.get();

                    } catch (ExecutionException error) {
                        Throwable cause = error.getCause();

                        if (!(cause instanceof ChunkFailureException)) {
                            throw error;
                        }

                        ChunkFailureException failure =
                                (ChunkFailureException) cause;

                        int requeueCount =
                                failedChunkAttempts.merge(
                                        failure.range.start,
                                        1,
                                        Integer::sum);

                        if (requeueCount > MAX_CHUNK_REQUEUES) {
                            throw error;
                        }

                        System.out.printf(
                                "Both paths failed for range %d-%d; "
                                        + "requeueing (%d/%d)%n",
                                failure.range.start,
                                failure.range.end,
                                requeueCount,
                                MAX_CHUNK_REQUEUES);

                        submitChunk(
                                completionService,
                                0,
                                "Path " + host1 + ":" + port1,
                                path5000,
                                fileId,
                                1,
                                "Path " + host2 + ":" + port2,
                                path5001,
                                failure.range);

                        continue;
                    }

                    copyChunk(
                            assembledData,
                            completed.chunk,
                            assembledStart);

                    failedChunkAttempts.remove(
                            completed.chunk.start);

                    if (completed.pathIndex == 0) {
                        path5000TotalMillis +=
                                completed.chunk.elapsedMillis;
                        path5000ChunkCount++;
                        path5000Bytes += completed.chunk.data.length;
                    } else {
                        path5001TotalMillis +=
                                completed.chunk.elapsedMillis;
                        path5001ChunkCount++;
                        path5001Bytes += completed.chunk.data.length;
                    }

                    completedChunks++;
                    completedBytes += completed.chunk.data.length;

                    if (completedChunks % PROGRESS_INTERVAL == 0
                                || completedChunks == chunksToDownload) {
                        double progressElapsedSeconds =
                                (System.nanoTime() - concurrentStart)
                                        / 1_000_000_000.0;

                        double progressPercentage =
                                completedBytes * 100.0 / fileSize;

                        double speedKiloBytesPerSecond =
                                completedBytes
                                        / 1024.0
                                        / progressElapsedSeconds;

                        double path5000SpeedKiloBytesPerSecond =
                                path5000Bytes
                                        / 1024.0
                                        / progressElapsedSeconds;

                        double path5001SpeedKiloBytesPerSecond =
                                path5001Bytes
                                        / 1024.0
                                        / progressElapsedSeconds;

                        System.out.printf(
                                "\nProgress: %d/%d chunks done(%.2f%%)"
                                        + "\n%d/%d bytes\ntime elapsed: %.2f s"
                                        + "\nspeed: %.2f KB/s%n",
                                completedChunks,
                                chunksToDownload,
                                progressPercentage,
                                completedBytes,
                                fileSize,
                                progressElapsedSeconds,
                                speedKiloBytesPerSecond);

                        System.out.printf(
                                "\nPath %s:%d speed: %.2f KB/s%n",
                                host1,
                                port1,
                                path5000SpeedKiloBytesPerSecond);

                        System.out.printf(
                                "Path %s:%d speed: %.2f KB/s%n",
                                host2,
                                port2,
                                path5001SpeedKiloBytesPerSecond);

                        if (path5000.hasRttEstimate) {
                            System.out.printf(
                                    "\nPath %s:%d"
                                            +  "\nRTT: %.3f ms, "
                                            + "\nSRTT: %.3f ms, "
                                            + "\nRTT_VAR: %.3f ms, "
                                            + "\nRTO: %.3f ms%n",
                                    host1,
                                    port1,
                                    path5000.RTT,
                                    path5000.SRTT,
                                    path5000.RTT_VAR,
                                    path5000.RTO);
                        }

                        if (path5001.hasRttEstimate) {
                            System.out.printf(
                                    "\nPath %s:%d"
                                            + "\nRTT: %.3f ms, "
                                            + "\nSRTT: %.3f ms, "
                                            + "\nRTT_VAR: %.3f ms, "
                                            + "\nRTO: %.3f ms%n",
                                    host2,
                                    port2,
                                    path5001.RTT,
                                    path5001.SRTT,
                                    path5001.RTT_VAR,
                                    path5001.RTO);
                        }

                        System.out.printf(
                                "\nPath %s:%d observed timeout rate: %.2f%%%n",
                                host1,
                                port1,
                                path5000.getObservedLossRate());

                        System.out.printf(
                                "Path %s:%d observed timeout rate: %.2f%%%n",
                                host2,
                                port2,
                                path5001.getObservedLossRate());
                    }

                    if (nextRangeIndex < chunksToDownload) {
                        if (completed.pathIndex == 0) {
                            submitChunk(
                                    completionService,
                                    0,
                                    "Path " + host1 + ":" + port1,
                                    path5000,
                                    fileId,
                                    1,
                                    "Path " + host2 + ":" + port2,
                                    path5001,
                                    plannedRanges.get(nextRangeIndex++));
                        } else {
                            submitChunk(
                                    completionService,
                                    1,
                                    "Path " + host2 + ":" + port2,
                                    path5001,
                                    fileId,
                                    0,
                                    "Path " + host1 + ":" + port1,
                                    path5000,
                                    plannedRanges.get(nextRangeIndex++));
                        }
                    }
                }

                double elapsedMillis =
                        (System.nanoTime() - concurrentStart)
                                / 1_000_000.0;

                double elapsedSeconds =
                        elapsedMillis / 1000.0;

                double overallSpeedKiloBytesPerSecond =
                        assembledData.length
                                / 1024.0
                                / elapsedSeconds;

                double path5000SpeedKiloBytesPerSecond =
                        path5000Bytes
                                / 1024.0
                                / elapsedSeconds;

                double path5001SpeedKiloBytesPerSecond =
                        path5001Bytes
                                / 1024.0
                                / elapsedSeconds;

                double path5000LossRate =
                        path5000.getObservedLossRate();

                double path5001LossRate =
                        path5001.getObservedLossRate();

                double path5000AverageMillis =
                        path5000TotalMillis / path5000ChunkCount;
                double path5001AverageMillis =
                        path5001TotalMillis / path5001ChunkCount;

                System.out.printf(
                        "\nAverage path %s:%d time: %.3f ms/chunk%n",
                        host1,
                        port1,
                        path5000AverageMillis);

                System.out.printf(
                        "Average path %s:%d time: %.3f ms/chunk%n",
                        host2,
                        port2,
                        path5001AverageMillis);

                System.out.println(
                        "Assembled parallel bytes: "
                                + assembledData.length);

                System.out.printf(
                        "Parallel download took %.3f ms%n",
                        elapsedMillis);

                int verifyLength =
                        Math.min(VERIFY_BYTES, assembledData.length);
                long verifyEnd = assembledStart + verifyLength - 1;

                byte[] sequentialVerification =
                        path5000.downloadRange(
                                fileId,
                                assembledStart,
                                verifyEnd);

                byte[] parallelVerification =
                        Arrays.copyOf(assembledData, verifyLength);

                boolean contentMatches =
                        Arrays.equals(
                                parallelVerification,
                                sequentialVerification);

                System.out.println(
                        "First " + verifyLength
                                + " bytes match sequential download: "
                                + contentMatches);

                System.out.println("Expected file bytes: " + fileSize);

                String originalFileName =
                        selectedFile.getFile_name();

                Path outputPath =
                        Paths.get("downloaded_" + originalFileName);

                Files.write(outputPath, assembledData);

                String md5 = md5Hex(assembledData);

                System.out.println("\n===== Download summary =====");

                System.out.println(
                        "File ID: " + fileId);

                System.out.println(
                        "Total bytes: " + assembledData.length);

                System.out.printf(
                        "Total time: %.3f seconds%n",
                        elapsedSeconds);

                System.out.printf(
                        "Overall speed: %.2f KB/s%n",
                        overallSpeedKiloBytesPerSecond);

                System.out.printf(
                        "Path %s:%d: %.2f KB/s, "
                                + "average RTT %.3f ms, "
                                + "observed timeout rate %.2f%%%n",
                        host1,
                        port1,
                        path5000SpeedKiloBytesPerSecond,
                        path5000.SRTT,
                        path5000LossRate);

                System.out.printf(
                        "Path %s:%d: %.2f KB/s, "
                                + "average RTT %.3f ms, "
                                + "observed timeout rate %.2f%%%n",
                        host2,
                        port2,
                        path5001SpeedKiloBytesPerSecond,
                        path5001.SRTT,
                        path5001LossRate);

                System.out.println(
                        "Complete file assembled: "
                                + (assembledData.length == fileSize));

                System.out.println(
                        "MD5 of downloaded file: " + md5);

                System.out.println(
                        "Saved downloaded file: "
                                + outputPath.toAbsolutePath());

                System.out.println(
                        "Saved bytes: "
                                + Files.size(outputPath));

                } finally {
                    executor.shutdown();
                }

                System.out.println(
                        "Finished processing file "
                                + fileId + ".\n");
            }

            // Detailed file-list output is commented out during loss testing.
            // System.out.println("Files reported by the server:");
            // for (FileDescriptor file : filesFromPath5000) {
            //     System.out.println("  id=" + file.getFile_id()
            //             + ", name=" + file.getFile_name());
            // }

        }
    }
}
