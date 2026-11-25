package edu.swe307.expenses;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.SocketTimeoutException;
import java.util.regex.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
class HdfsPhotos {
    private static final Pattern PHOTO_PATH = Pattern.compile("/project3/employees/[a-z]+\\.jpg");
    private static final int MAX_PHOTO_BYTES = 2 * 1024 * 1024;

    byte[] read(String photoPath) {
        if (photoPath == null || photoPath.isBlank()) {
            throw new ApiError(HttpStatus.NOT_FOUND, "Employee photo not found");
        }
        if (!PHOTO_PATH.matcher(photoPath).matches()) {
            throw new ApiError(HttpStatus.SERVICE_UNAVAILABLE, "Invalid stored employee photo path");
        }
        String webPath = "/webhdfs/v1" + photoPath;
        try {
            HttpURLConnection nameNode = open(URI.create("http://127.0.0.1:9870" + webPath + "?op=OPEN"));
            try {
                int status = nameNode.getResponseCode();
                if (status == 307) {
                    return readDataNode(nameNode.getHeaderField("Location"), webPath);
                }
                return image(nameNode, status);
            } finally {
                nameNode.disconnect();
            }
        } catch (SocketTimeoutException error) {
            throw new ApiError(HttpStatus.GATEWAY_TIMEOUT, "HDFS photo read timed out");
        } catch (IOException | IllegalArgumentException error) {
            throw new ApiError(HttpStatus.SERVICE_UNAVAILABLE, "HDFS photo service is unavailable");
        }
    }

    private byte[] readDataNode(String location, String webPath) throws IOException {
        if (location == null) {
            throw new IOException("Missing WebHDFS redirect");
        }
        URI target = URI.create(location);
        if (!"http".equals(target.getScheme()) || !"127.0.0.1".equals(target.getHost())
                || target.getPort() != 9864 || target.getUserInfo() != null || !webPath.equals(target.getRawPath())) {
            throw new IOException("Unexpected WebHDFS redirect");
        }
        HttpURLConnection dataNode = open(target);
        try {
            return image(dataNode, dataNode.getResponseCode());
        } finally {
            dataNode.disconnect();
        }
    }

    private HttpURLConnection open(URI uri) throws IOException {
        HttpURLConnection connection = (HttpURLConnection) uri.toURL().openConnection(java.net.Proxy.NO_PROXY);
        connection.setInstanceFollowRedirects(false);
        connection.setConnectTimeout(2000);
        connection.setReadTimeout(3000);
        return connection;
    }

    private byte[] image(HttpURLConnection connection, int status) throws IOException {
        if (status == 404) {
            throw new ApiError(HttpStatus.NOT_FOUND, "Employee photo not found");
        }
        if (status != 200) {
            throw new IOException("WebHDFS read failed");
        }
        try (var stream = connection.getInputStream()) {
            byte[] image = stream.readNBytes(MAX_PHOTO_BYTES + 1);
            if (image.length > MAX_PHOTO_BYTES || image.length < 3
                    || image[0] != (byte) 0xff || image[1] != (byte) 0xd8 || image[2] != (byte) 0xff) {
                throw new IOException("Unexpected employee photo bytes");
            }
            return image;
        }
    }
}
