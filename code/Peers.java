import java.util.HashSet;
import java.util.Set;

public class Peers {
    private final Set<PeerID> peers;

    public Peers() {
        this.peers = new HashSet<>();
    }

    // Add a peer
    public void addPeer(PeerID peer) {
        peers.add(peer);
    }

    // Search for a peer using its IP address
    public PeerID findPeer(String ip, int port) {
        for (PeerID peer : peers) {
            if (peer.ip.equals(ip)  && peer.port == port) {
                return peer;
            }
        }
        return null; // Peer not found
    }

    // Search for a peer using its tracker-assigned ID.
    public PeerID findPeer(int id) {
        for (PeerID peer : peers) {
            if (peer.getId() == id) {
                return peer;
            }
        }
        return null;
    }

    // Remove a peer using its IP address
    public void removePeer(String ip, int port) {
        PeerID peer = findPeer(ip, port);

        if (peer != null) {
            peers.remove(peer);
        }

    }

    // Get all peers
    public Set<PeerID> getPeers() {
        return new HashSet<>(peers);
    }
}

