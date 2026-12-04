import java.io.IOException;
import java.io.FileWriter;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class Tracker implements Runnable {
    ///COLLECTIONS
    private final Peers peers;
    private final List<File> files = Collections.synchronizedList(new ArrayList<>()); // List of files being tracked
    private final HashMap<PeerID, List<String>> receivedFiles; // Tracks which files each peer has received
    private final HashMap<PeerID, Map<String, Set<Integer>>> receivedChunks; // Tracks which chunks of each file each peer has received

    private static int nextId = 1; // Next available ID for new peers
    private final Random randomPeer = new Random(); // Random number generator for selecting random peers to get chunks from
    private volatile boolean running = true;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(); // Scheduler for periodic tasks

    ///CONNECTIONS
    DatagramPacket sendPacket;
    DatagramSocket trackerListenSocket;
    DatagramSocket trackerSendSocket;

    ///METHODS
    //Constructor
    public Tracker() throws SocketException {
        int trackerPort = 5000;

        try(FileWriter portFile = new FileWriter("port.txt")){
            portFile.write(Integer.toString(trackerPort));
        } catch(IOException e){
            e.printStackTrace();
        }

        peers = new Peers();
        receivedFiles = new HashMap<>();
        receivedChunks = new HashMap<>();
        trackerListenSocket = new DatagramSocket(trackerPort);
        trackerSendSocket = new DatagramSocket();
    }

    // Method: startReconciliation
    // Purpose: Periodically notifies peers about available chunks
    // Input: None
    public void startReconciliation() {
        scheduler.scheduleAtFixedRate(
                this::notifyPeers,
                5,
                5,
                TimeUnit.SECONDS
        );
    }

    //Method: handleCreation
    //Purpose: Handles a new peer connection
    //Input: (String msg) - the message received from the peer
    //       (DatagramPacket packet) - the packet received from the peer
    public void handleCreation(String msg, DatagramPacket packet){
        //FORMAT: CREATE_PEER|NUM_FILES|FILE_NAME:FILE_SIZE|...|END
        String[] split = msg.split("\\|");
        String ip = packet.getAddress().getHostAddress();
        int port = packet.getPort();
        PeerID p = new PeerID(nextId++, ip, port);

        for(int i = 2; i < split.length && !split[i].equals("END"); i++){
            String[] data = split[i].split(":");
            long fileSize = Long.parseLong(data[1]);
            File file = findFile(data[0]);

            if(file == null){
                file = new File(data[0], fileSize);
                files.add(file);
            }

            // Add the new peer as an owner of all chunks of the file
            for(int chunkIndex = 0; chunkIndex < file.numChunks; chunkIndex++){
                file.addChunkOwner(chunkIndex, p);
            }
        }

        // Initialize the received files and chunks for the new peer
        receivedFiles.put(p, new ArrayList<>());
        receivedChunks.put(p, new HashMap<>());
        peers.addPeer(p);

        display(msg, p.getId());
        sendIdToPeer(p);
        notifyPeers();
    }

    //Method: sendIdToPeer
    //Purpose: Sends the assigned ID to the peer
    //Input: (PeerID p) - the peer to send the ID to
    public void sendIdToPeer(PeerID p){
        String message = "PEER_ID|" + p.getId();
        byte[] data = message.getBytes(StandardCharsets.UTF_8);

        try {
            sendPacket = new DatagramPacket(data, data.length, InetAddress.getByName(p.getIp()), p.getPort());
            trackerSendSocket.send(sendPacket);

        } catch(IOException e){
            e.printStackTrace();
        }
    }

    //Method: notifyPeers
    //Purpose: Notifies all peers about available chunks from other peers
    //Input: None
    public void notifyPeers(){
        Set<PeerID> allPeers = peers.getPeers();

        for(File f : files){
            for(int chunkIndex = 0; chunkIndex < f.numChunks; chunkIndex++) {
                Set<PeerID> owners = f.chunkOwners.get(chunkIndex); // Get the set of peers that own this chunk

                if(owners == null || owners.isEmpty()) continue;

                Set<PeerID> peersToNotify = new HashSet<>(allPeers);
                peersToNotify.removeAll(owners); // Remove owners from the set of peers to notify

                for(PeerID p : peersToNotify){
                    // Randomly select an owner of the chunk to notify the peer about
                    List<PeerID> sources = new ArrayList<>(owners);
                    PeerID owner = sources.get(randomPeer.nextInt(sources.size()));

                    //FORMAT: NEW_CHUNK|FILE_NAME|CHUNK_INDEX|TOTAL_CHUNKS|OWNER_IP|OWNER_PORT
                    String message = "NEW_CHUNK|" + f.fileName + "|" + chunkIndex + "|" + f.numChunks + "|" + owner.getIp() + "|" + owner.getPort();
                    byte[] data = message.getBytes(StandardCharsets.UTF_8);

                    try {
                        sendPacket = new DatagramPacket(data, data.length, InetAddress.getByName(p.getIp()), p.getPort());
                        trackerSendSocket.send(sendPacket);

                    } catch(IOException e){
                        e.printStackTrace();
                     }
                }
            }
        }
    }

    //Method: handleUpdate
    //Purpose: Handles updates from peers about acquired chunks
    //Input: (String msg) - the message received from the peer
    public void handleUpdate(String msg){
        //FORMAT: UPDATE_PEER|PEER_ID|CHUNK_INDEX|TOTAL_CHUNKS|FILE_NAME
        String[] split = msg.split("\\|");
        int peerId = Integer.parseInt(split[1]);
        int chunkIndex = Integer.parseInt(split[2]);
        int totalChunks = Integer.parseInt(split[3]);
        String fileName = split[4];

        PeerID p = peers.findPeer(peerId);

        if(p != null){
            // Update the received chunks for the peer
            Map<String, Set<Integer>> processingFiles = receivedChunks.get(p);
            // Get or create the set of received chunks for the file
            Set<Integer> fileChunks = processingFiles.computeIfAbsent(fileName, k -> new HashSet<>()); //


            if(fileChunks.add(chunkIndex)){
                File file = findFile(fileName);

                // Add the chunk index to the set of received chunks for the file
                if(file != null) file.addChunkOwner(chunkIndex, p);

                // If the peer has received all chunks of the file, add the file to the list of received files for the peer
                if(fileChunks.size() >= totalChunks && !receivedFiles.get(p).contains(fileName)) receivedFiles.get(p).add(fileName);
            }
        }

        display(msg, peerId);
    }

    //Method: handleGoodbye
    //Purpose: Handles goodbye messages from peers
    //Input: (String msg) - the message received from the peer
    public void handleGoodbye(String msg){
        //FORMAT: GOODBYE|PEER_ID
        String[] split = msg.split("\\|");
        int peerId = Integer.parseInt(split[1]);
        PeerID peer = peers.findPeer(peerId);

        display(msg, peerId);

        for(File f : files) {
            for(Set<PeerID> owners : f.chunkOwners.values()) {
                owners.remove(peer);
            }
        }

        receivedFiles.remove(peer);
        receivedChunks.remove(peer);
        peers.removePeer(peer.getIp(), peer.getPort());

    }

    //Method: findFile
    //Purpose: Finds a file by name in the list of files
    //Input: (String name) - the name of the file to find
    //Output: (File) - the found file or null if not found
    private File findFile(String name){
        for(File f : files){
            if(f.fileName.equals(name)) return f;
        }
        return null;
    }

    //Method: display
    //Purpose: Displays messages to the console in a synchronized manner
    //Input: (String msg) - the message to display
    //       (int peerId) - the ID of the peer associated with the message
    public void display(String msg, int peerId){
        String[] split = msg.split("\\|");

        if(msg.startsWith("CREATE_PEER")){
            //FORMAT: CREATE_PEER|NUM_FILES|FILE_NAME:NUM_CHUNKS|...|END
            int numFiles = Integer.parseInt(split[1]);
            synchronized (System.out) {
                System.out.println("PEER " + peerId + " CONNECT: OFFERS " + numFiles);
            }

            for(int i = 2; i < split.length; i++){
                if(split[i].equals("END")) break;

                String[] data = split[i].split(":");
                File f = findFile(data[0]);
                synchronized (System.out) {
                    System.out.println(peerId + "    " + data[0] + " " + f.numChunks);
                }

            }
        }

        if(msg.startsWith("UPDATE_PEER")){
            //FORMAT: UPDATE_PEER|PEER_ID|CHUNK_INDEX|TOTAL_CHUNKS|FILE_NAME
            int chunkIndex = Integer.parseInt(split[2]) + 1;
            String totalChunks = split[3];
            String fileName = split[4];
            synchronized (System.out) {
                System.out.println("PEER " + peerId + " ACQUIRED: " + chunkIndex + "/" + totalChunks + " " + fileName);
            }
        }

        if(msg.startsWith("GOODBYE")){
            //FORMAT: GOODBYE|PEER_ID
            PeerID peer = peers.findPeer(peerId);
            if(peer != null) {
                List<String> filenames = receivedFiles.get(peer);
                synchronized (System.out) {
                    System.out.println("PEER " + peerId + " DISCONNECT: RECEIVED " + filenames.size());
                    for(String name:filenames) {
                        System.out.println(peerId + "    " + name);
                    }
                }
            }
        }
    }

    //Method: run
    //Purpose: Main loop for the tracker to listen for incoming messages from peers
    //Input: None
    @Override public void run(){
        byte[] buffer = new byte[4096];
        startReconciliation();

        while(running){

            DatagramPacket packet = new DatagramPacket(buffer,buffer.length);

            try {
                trackerListenSocket.receive(packet);

            } catch(Exception e){
                if(!running) break;
                continue;
            }

            String msg = new String(packet.getData(), packet.getOffset(), packet.getLength(), StandardCharsets.UTF_8).trim();

            if(msg.startsWith("CREATE_PEER")) handleCreation(msg,packet);

            else if(msg.startsWith("UPDATE_PEER")) handleUpdate(msg);

            else if(msg.startsWith("GOODBYE")) handleGoodbye(msg);
        }
    }

    //Main method to start the tracker
    public static void main(String[] args) throws SocketException {
        new Tracker().run();
    }
}
