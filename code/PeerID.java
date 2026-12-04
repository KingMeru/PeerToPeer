public class PeerID {
    String ip;
    int id;
    int port;

    public PeerID(int id, String ip, int port) {
        this.ip = ip;
        this.id = id;
        this.port = port;
    }

    public int getId() {
        return id;
    }

    public int getPort() {
        return port;
    }

    public String getIp() {
        return ip;
    }
}
