package edu.swe307.expenses;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.dao.DataAccessException;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/employees")
class EmployeeController {
    private static final BigDecimal ZERO = new BigDecimal("0.00");
    private static final Pattern EMPLOYEE_ID = Pattern.compile("[0-9]{1,10}");
    private final EmployeeRepository employees;
    private final SparkTotalsClient totals;
    private final HdfsPhotos photos;

    EmployeeController(EmployeeRepository employees, SparkTotalsClient totals, HdfsPhotos photos) {
        this.employees = employees;
        this.totals = totals;
        this.photos = photos;
    }

    @GetMapping
    ResponseEntity<List<EmployeeProfile>> list() {
        var profiles = employees.list();
        var payments = totals.all();
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(profiles.stream().map(profile -> profile(profile, payments)).toList());
    }

    @GetMapping("/{employeeId}")
    ResponseEntity<EmployeeProfile> one(@PathVariable("employeeId") String employeeId) {
        var employee = requireEmployee(employeeId);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore())
                .body(profile(employee, totals.forEmployee(employee.id())));
    }

    @GetMapping("/{employeeId}/photo")
    ResponseEntity<byte[]> photo(@PathVariable("employeeId") String employeeId) {
        var employee = requireEmployee(employeeId);
        return ResponseEntity.ok().contentType(MediaType.IMAGE_JPEG).body(photos.read(employee.photoPath()));
    }

    private EmployeeRepository.Employee requireEmployee(String value) {
        if (!EMPLOYEE_ID.matcher(value).matches()) {
            throw new ApiError(HttpStatus.BAD_REQUEST, "Employee ID must be a positive integer");
        }
        long id = Long.parseLong(value);
        if (id < 1 || id > 0xffff_ffffL) {
            throw new ApiError(HttpStatus.BAD_REQUEST, "Employee ID is out of range");
        }
        return employees.find(id).orElseThrow(() -> new ApiError(HttpStatus.NOT_FOUND, "Employee not found"));
    }

    private EmployeeProfile profile(EmployeeRepository.Employee employee, Map<Long, BigDecimal> payments) {
        String photoUrl = employee.photoPath() == null || employee.photoPath().isBlank()
                ? null : "/api/employees/" + employee.id() + "/photo";
        return new EmployeeProfile(employee.id(), employee.name(), employee.managerName(), employee.salary(),
                employee.commission(), employee.department(), photoUrl, payments.getOrDefault(employee.id(), ZERO));
    }

    @ExceptionHandler(ApiError.class)
    ResponseEntity<Map<String, String>> apiError(ApiError error) {
        return ResponseEntity.status(error.status).contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("error", error.getMessage()));
    }

    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<Map<String, String>> databaseError() {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("error", "Employee database is unavailable"));
    }

    public record EmployeeProfile(long employeeId, String name, String managerName, BigDecimal salary,
                                  BigDecimal commission, String department, String photoUrl, BigDecimal totalExpense) {}
}
