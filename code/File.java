import java.util.HashSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

public class File {
    String fileName;
    int numChunks;
    private long fileSize;
    Map<Integer, Set<PeerID>> chunkOwners;

    File(String fileName, long filesize) {
        this.fileName = fileName;
        this.fileSize = filesize;
        this.numChunks = (int) Math.ceil( (double)filesize / 512 );
        this.chunkOwners = new HashMap<>();

    }

    // Track which peers can provide each individual chunk.
    public void addChunkOwner(int chunkIndex, PeerID peer) {
        chunkOwners.computeIfAbsent(chunkIndex, k -> new HashSet<>()).add(peer);
    }
}
