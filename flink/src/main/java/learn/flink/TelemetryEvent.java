package learn.flink;

/** A Flink POJO containing one sensor reading. */
public class TelemetryEvent {
    public String deviceId;
    public long timestampMillis;
    public int speed;

    public TelemetryEvent() {
    }

    private TelemetryEvent(String deviceId, long timestampMillis, int speed) {
        this.deviceId = deviceId;
        this.timestampMillis = timestampMillis;
        this.speed = speed;
    }

    static TelemetryEvent parse(String reading) {
        String[] fields = reading.split(",", -1);
        if (fields.length != 3 || fields[0].isBlank()) {
            throw new IllegalArgumentException("Expected deviceId,timestampMillis,speed");
        }

        return new TelemetryEvent(
                fields[0].trim(),
                Long.parseLong(fields[1].trim()),
                Integer.parseInt(fields[2].trim()));
    }
}
