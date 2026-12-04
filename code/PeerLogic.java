import java.io.File;
import java.io.FileNotFoundException;
import java.io.RandomAccessFile;
import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class PeerLogic implements Runnable {
    private static final String STOP_REQUEST_WORKER = "STOP_REQUEST_WORKER";
    private final PeerID tracker;
    private int id;
    private final int chunkSize;
    private final long minUpTime;
    private long startTime;

    ///CONNECTION SECTION
    DatagramPacket sendPacket;
    DatagramSocket peerUDPSocket;

    private volatile boolean running = true;

    ///COLLECTIONS
    private final BlockingQueue<String> incomingQueue = new LinkedBlockingQueue<>(); // Queue for incoming messages to be processed by the worker thread
    private final List<String> downloaded = Collections.synchronizedList(new ArrayList<>()); // List of files that have been fully downloaded by this peer

    // Map to track files currently being downloaded and their associated DownloadFile objects
    private final Map<String, DownloadFile> downloading = new HashMap<>(); //

    ///METHODS
    //Constructor
    public PeerLogic(String trackerIp, int trackerPort, int minAlive) throws SocketException {
        tracker = new PeerID(0, trackerIp, trackerPort);
        chunkSize = 512;
        peerUDPSocket = new DatagramSocket();
        minUpTime = minAlive * 1_000_000_000L; //Convert to nanoseconds
        trackerHandshake();
    }

    //Method: trackerHandshake
    //Purpose: Sends a handshake message to the tracker with the list of files this peer has
    //Input: None
    public void trackerHandshake(){
        //FORMAT: CREATE_PEER|NUM_FILES|FILENAME:FILE_SIZE|FILENAME:FILE_SIZE|...|END
        File dir = new File("Shared");
        File[] files = dir.listFiles(file -> file.isFile() && !file.getName().startsWith(".")); //GET ALL FILES IN THE DIRECTORY

        StringBuilder message = new StringBuilder("CREATE_PEER|");
        if(files == null || files.length == 0){
            message.append("0|END");

        } else {
            message.append(files.length);
            for(File file : files){
                String fileName = file.getName();

                downloaded.add(fileName);

                message.append('|').append(fileName).append(':').append(file.length());
            }
            message.append("|END");
        }

        byte[] data = message.toString().getBytes(StandardCharsets.UTF_8);

        try {
            sendPacket = new DatagramPacket(data, data.length, InetAddress.getByName(tracker.getIp()), tracker.getPort());
            peerUDPSocket.send(sendPacket);

        } catch(IOException e){
            e.printStackTrace();
        }
    }

    //Method: handlePeerId
    //Purpose: Handles the peer ID assignment from the tracker
    //Input: (String msg) - the message received from the tracker
    public void handlePeerId(String msg){
        String[] split = msg.split("\\|");
        id = Integer.parseInt(split[1]);
    }

    //Method: handleNewChunk
    //Purpose: Handles the notification of a new chunk available for download
    //Input: (String msg) - the message received from the tracker
    public void handleNewChunk(String msg) throws FileNotFoundException {
        //FORMAT: NEW_CHUNK|FILENAME|CHUNK_INDEX|NUM_CHUNKS|SOURCE_IP|SOURCE_PORT
        String[] fields = msg.split("\\|");
        String name = fields[1];

        int total = Integer.parseInt(fields[3]);

        // If the file has already been downloaded, ignore the new chunk notification
        if(downloaded.contains(name)) return;

        // If the file is not already being downloaded, create a new DownloadFile object for it
        if(!downloading.containsKey(name)){
            downloading.put(name,new DownloadFile(name,total));
        }

        // Add the new chunk notification to the incoming queue so that the worker thread can process the request the chunk from the source peer
        incomingQueue.add(msg);
    }

    //Thread: processRequest
    //Purpose: Processes incoming requests for file chunks and sends file chunk requests
    private class processRequest extends Thread {

        //Method: requestDownload
        //Purpose: Sends a request to another peer for a specific file chunk
        //Input: (String msg) - the message containing the file chunk request details
        private void requestDownload(String msg) throws IOException {
            //FORMAT: NEW_CHUNK|FILENAME|CHUNK_INDEX|NUM_CHUNKS|SOURCE_IP|SOURCE_PORT
            String[] fields = msg.split("\\|");
            String request = "FILE_REQUEST|" + fields[1] + "|" + fields[2];

            byte[] data = request.getBytes(StandardCharsets.UTF_8);

            DatagramPacket packet = new DatagramPacket(data, data.length, InetAddress.getByName(fields[4]), Integer.parseInt(fields[5]));
            peerUDPSocket.send(packet);
        }

        //Method: honourRequest
        //Purpose: Honors a request from another peer for a specific file chunk
        //Input: (String msg) - the message containing the file chunk request details
        private void honourRequest(String msg) throws IOException {
            // FORMAT: FILE_REQUEST|FILENAME|CHUNK_INDEX|DEST_IP|DEST_PORT
            String[] fields = msg.split("\\|");
            String sourceIp = fields[3];
            int sourcePort = Integer.parseInt(fields[4]);
            int chunkIndex = Integer.parseInt(fields[2]);

            String fileName = fields[1];
            byte[] fileNameBytes = fileName.getBytes(StandardCharsets.UTF_8);

            String header = "REQUESTED_FILE";
            byte[] headerBytes = header.getBytes(StandardCharsets.UTF_8);

            try(RandomAccessFile input = new RandomAccessFile("Shared/"+ fileName,"r")) {
                byte[] buffer = new byte[chunkSize];

                //navigate to chunk index to read and store the amount of bytes read
                input.seek((long) chunkIndex * 512);
                int bytesRead = input.read(buffer);

                if(bytesRead < 0 ) return;

                //Create Byte Buffer with
                //FORMAT: [HEADER_LENGTH][REQUESTED_FILE][FILENAME_LENGTH][FILENAME][CHUNK_INDEX][CHUNK_DATA]
                ByteBuffer frame = ByteBuffer.allocate(4 + headerBytes.length + 4 + fileNameBytes.length + 4 + bytesRead);

                frame.putInt(headerBytes.length);
                frame.put(headerBytes);
                frame.putInt(fileNameBytes.length);
                frame.put(fileNameBytes);
                frame.putInt(chunkIndex);
                frame.put(buffer,0, bytesRead);

                byte[] data = frame.array();
                DatagramPacket packet = new DatagramPacket(data, data.length, InetAddress.getByName(sourceIp), sourcePort);
                peerUDPSocket.send(packet);
            }
        }

        //Method: run
        //Purpose: Main loop for processing incoming requests and sending file chunk requests
        @Override public void run(){
            while(!isInterrupted()){
                String request;
                try {
                    request = incomingQueue.take();
                }
                catch(InterruptedException e){
                    continue;
                }

                if(STOP_REQUEST_WORKER.equals(request)) return;

                try {
                    if(request.startsWith("NEW_CHUNK")) {
                        requestDownload(request);
                    }
                    else if(request.startsWith("FILE_REQUEST")) {
                        honourRequest(request);
                    }
                } catch(IOException e){
                    System.err.println("Peer request failed: "+e.getMessage());
                }
            }
        }
    }

    //Method: handleDownload
    //Purpose: Handles the download of a file chunk from another peer
    //Input: (DatagramPacket packet) - the packet containing the file chunk data
    public void handleDownload(DatagramPacket packet) throws IOException {
        //FORMAT: [HEADER_LENGTH][REQUESTED_FILE][FILENAME_LENGTH][FILENAME][CHUNK_INDEX][CHUNK_DATA]
        ByteBuffer frame = ByteBuffer.wrap(packet.getData(),packet.getOffset(),packet.getLength());

        int headerLength = frame.getInt();
        frame.position(frame.position() + headerLength);

        int fileNameLength = frame.getInt();
        byte[] fileNameBytes = new byte[fileNameLength];
        frame.get(fileNameBytes);
        String fileName = new String(fileNameBytes,StandardCharsets.UTF_8);

        int chunkIndex = frame.getInt();

        byte[] chunkData = new byte[frame.remaining()];
        frame.get(chunkData);

        DownloadFile file = downloading.get(fileName);
        if(file == null) return;

        updateTracker(fileName, chunkIndex, file.totalChunks);

        //All chunks acquired
        if(file.writeChunk(chunkIndex,chunkData)) {
            downloaded.add(fileName);
            downloading.remove(fileName);
        }
    }

    //Method: updateTracker
    //Purpose: Sends an update to the tracker about the acquired chunk of a file
    //Input: (String filename) - the name of the file
    //       (int chunk) - the index of the acquired chunk
    //       (int total) - the total number of chunks for the file
    public void updateTracker(String filename, int chunk, int total) throws UnknownHostException {
        //FORMAT: UPDATE_PEER|PEER_ID|CHUNK_ACQUIRED|TOTAL_CHUNKS|FILENAME|END
        String message = "UPDATE_PEER|" + id + "|" + chunk + "|" + total + "|" + filename + "|END";

        byte[] data = message.getBytes(StandardCharsets.UTF_8);

        sendPacket = new DatagramPacket(data, data.length, InetAddress.getByName(tracker.getIp()), tracker.getPort());

        try{
            peerUDPSocket.send(sendPacket);
        }catch(IOException e){
            e.printStackTrace();
        }
    }

    //Method: hasMinimumUptimeElapsed
    //Purpose: Checks if the minimum uptime for the peer has elapsed
    //Input: None
    //Output: (boolean) - true if the minimum uptime has elapsed, false otherwise
    public boolean hasMinimumUptimeElapsed(){
        return System.nanoTime() - startTime >= minUpTime;
    }

    //Method: sendGoodbyeAndClose
    //Purpose: Sends a goodbye message to the tracker and closes the peer's UDP socket and worker thread
    //Input: (Thread worker) - the thread handling incoming requests
    private void sendGoodbyeAndClose(Thread worker){
        incomingQueue.clear();
        var offer = incomingQueue.offer(STOP_REQUEST_WORKER);

        try{
            worker.join();
        }catch(InterruptedException e){
            Thread.currentThread().interrupt();
            return;
        }

        String bye = "GOODBYE|" + id;
        byte[] data = bye.getBytes(StandardCharsets.UTF_8);

        try{
            sendPacket = new DatagramPacket(data, data.length, InetAddress.getByName(tracker.getIp()), tracker.getPort());
            peerUDPSocket.send(sendPacket);
        }catch(IOException e){
            e.printStackTrace();
        }

        peerUDPSocket.close();
        displayFiles();
    }

    //Method: displayFiles
    //Purpose: Displays the list of files downloaded by the peer
    //Input: None
    private void displayFiles(){
        System.out.println("PEER "+ id + " SHUTDOWN: HAS " + downloaded.size());

        synchronized(downloaded){
            for(String name : downloaded){
                System.out.println(id + "    " + name);
            }
        }
    }

    //Method: run
    //Purpose: Main loop for the peer to listen for incoming messages from the tracker and other peers
    //Input: None
    @Override public void run(){
        byte[] buffer = new byte[4096];

        processRequest worker = new processRequest();
        worker.start();

        startTime = System.nanoTime();

        // Set a timeout for the peer's UDP socket to allow periodic checks for minimum uptime
        try{
            peerUDPSocket.setSoTimeout(1000);
        }catch(SocketException e){
            throw new RuntimeException(e);
        }

        while(running){
            if(hasMinimumUptimeElapsed()){
                running = false;
                sendGoodbyeAndClose(worker);
                break;
            }

            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);

            try{
                peerUDPSocket.receive(packet);

            }catch(SocketTimeoutException e){
                continue;
            }catch(IOException e){
                e.printStackTrace();
            }

            String msg = new String(packet.getData(),packet.getOffset(),packet.getLength(),StandardCharsets.UTF_8).trim();
            if(msg.startsWith("PEER_ID")) {
                handlePeerId(msg);
            }
            else if(msg.startsWith("NEW_CHUNK")) {
                try{
                    handleNewChunk(msg);

                }catch(FileNotFoundException e){
                    throw new RuntimeException(e);
                }
            } else if(msg.startsWith("FILE_REQUEST")) {
                incomingQueue.add(msg + "|" + packet.getAddress().getHostAddress() + "|" + packet.getPort());
            }
            else if(msg.startsWith("REQUESTED_FILE")){
                try{
                    handleDownload(packet);
                }catch(IOException e){
                    throw new RuntimeException(e);
                }
            }

            startTime = System.nanoTime();
        }
    }

    //Main method to start the peer logic
    public static void main(String[] args) throws SocketException {
        //Verify user input is complete
        if(args.length != 3 || args[0].isEmpty()) {
            System.out.println("Not enough arguments or too much arguments");
            System.exit(1);
        }

        //Get user input
        String trackerAddress = args[0];
        int trackerPort = Integer.parseInt(args[1]);
        int minUptime = Integer.parseInt(args[2]);

        //Create PeerLogic instance and start the peer
        PeerLogic peer = new PeerLogic(trackerAddress, trackerPort, minUptime);
        peer.run();
    }
}