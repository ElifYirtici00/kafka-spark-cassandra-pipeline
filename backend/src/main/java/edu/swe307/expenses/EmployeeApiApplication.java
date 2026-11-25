package edu.swe307.expenses;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.regex.Pattern;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class EmployeeApiApplication {
    private static final Pattern PASSWORD_LINE = Pattern.compile("PROJECT3_MYSQL_PASSWORD=([a-f0-9]{64})");

    public static void main(String[] args) {
        SpringApplication.run(EmployeeApiApplication.class, args);
    }

    @Bean
    HikariDataSource dataSource(@Value("${PROJECT3_MYSQL_CREDENTIAL_FILE}") String credential) throws IOException {
        Path path = Path.of(credential);
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)
                || !PosixFilePermissions.fromString("rw-------").containsAll(
                        Files.getPosixFilePermissions(path, LinkOption.NOFOLLOW_LINKS))) {
            throw new IOException("Expected a private Project 3 MySQL credential file");
        }
        var password = PASSWORD_LINE.matcher(Files.readString(path).strip());
        if (!password.matches()) {
            throw new IOException("Invalid Project 3 MySQL credential file format");
        }

        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:mysql://127.0.0.1:3306/expenseproject3?connectTimeout=2000&socketTimeout=3000");
        config.setUsername("expense_project3_app");
        config.setPassword(password.group(1));
        config.setReadOnly(true);
        config.setMaximumPoolSize(4);
        config.setMinimumIdle(0);
        config.setConnectionTimeout(3000);
        config.setInitializationFailTimeout(-1);
        return new HikariDataSource(config);
    }
}
