package edu.swe307.expenses;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class EmployeeRepository {
    private static final String PROFILES = """
            SELECT e.empno, e.ename, m.ename AS manager_name, e.sal, e.comm, d.dname, e.photo_path
            FROM employees AS e
            JOIN departments AS d ON d.deptno = e.deptno
            LEFT JOIN employees AS m ON m.empno = e.mgr
            """;
    private static final RowMapper<Employee> EMPLOYEE = (row, number) -> new Employee(
            row.getLong("empno"), row.getString("ename"), row.getString("manager_name"),
            row.getBigDecimal("sal"), row.getBigDecimal("comm"), row.getString("dname"),
            row.getString("photo_path"));

    private final JdbcClient jdbc;

    EmployeeRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    List<Employee> list() {
        return jdbc.sql(PROFILES + " ORDER BY e.empno").query(EMPLOYEE).list();
    }

    Optional<Employee> find(long id) {
        return jdbc.sql(PROFILES + " WHERE e.empno = :id").param("id", id).query(EMPLOYEE).optional();
    }

    record Employee(long id, String name, String managerName, BigDecimal salary,
                    BigDecimal commission, String department, String photoPath) {}
}
