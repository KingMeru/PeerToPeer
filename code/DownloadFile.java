import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.HashSet;
import java.util.Set;

public class DownloadFile {
    String filename;
    int totalChunks;
    Set<Integer> receivedChunks = new HashSet<>();
    RandomAccessFile outputFile;

    public DownloadFile(String filename, int totalChunks) throws FileNotFoundException {
        this.filename = filename;
        this.totalChunks = totalChunks;

        outputFile = new RandomAccessFile("Shared/" + filename, "rw");
    }

    //Method: writeChunk
    //Purpose: Writes a chunk of data to the file at the correct position based on the chunk index. If all chunks have been received, it closes the file.
    //Input: (int chunkIndex) - the index of the chunk to write
    //       (byte[] data) - the data of the chunk to write
    //Output: (boolean) - true if all chunks have been received and the file is complete, false otherwise
    public synchronized boolean writeChunk(int chunkIndex, byte[] data) throws IOException {
        int offset = chunkIndex * 512;
        outputFile.seek(offset);
        outputFile.write(data);

        receivedChunks.add(chunkIndex);
        if(receivedChunks.size() == totalChunks){
            outputFile.close();
            return true;
        }
        return false;
    }
}
