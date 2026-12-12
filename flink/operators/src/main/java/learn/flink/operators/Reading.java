package learn.flink.operators;

/**
 * Một reading tốc độ của xe, dùng chung cho các demo.
 *
 * <p>Flink coi class này là POJO vì class public, có constructor rỗng và các field public.
 * Nhờ đó Flink tự tạo serializer, và các hàm như {@code sum("speed")} tìm được field theo tên.
 */
public class Reading {
    public String deviceId;
    public long timestamp;
    public int speed;

    public Reading() {
    }

    public Reading(String deviceId, long timestamp, int speed) {
        this.deviceId = deviceId;
        this.timestamp = timestamp;
        this.speed = speed;
    }

    public static Reading of(String deviceId, long timestamp, int speed) {
        return new Reading(deviceId, timestamp, speed);
    }

    /** Đọc chuỗi {@code deviceId,timestamp,speed}. Ném IllegalArgumentException nếu sai định dạng. */
    public static Reading parse(String line) {
        String[] fields = line.split(",", -1);
        if (fields.length != 3 || fields[0].isBlank()) {
            throw new IllegalArgumentException("Expected deviceId,timestamp,speed but got: " + line);
        }
        return new Reading(fields[0].trim(), Long.parseLong(fields[1].trim()), Integer.parseInt(fields[2].trim()));
    }

    @Override
    public String toString() {
        return deviceId + " t=" + timestamp + " speed=" + speed;
    }
}
