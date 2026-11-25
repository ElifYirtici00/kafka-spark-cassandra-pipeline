CREATE DATABASE IF NOT EXISTS expenseproject3 CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE expenseproject3;

CREATE TABLE IF NOT EXISTS departments (
    deptno INT UNSIGNED PRIMARY KEY,
    dname VARCHAR(64) NOT NULL,
    loc VARCHAR(64) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS employees (
    empno INT UNSIGNED PRIMARY KEY,
    ename VARCHAR(64) NOT NULL,
    job VARCHAR(64) NOT NULL,
    mgr INT UNSIGNED NULL,
    hiredate DATE NOT NULL,
    sal DECIMAL(12,2) NOT NULL,
    comm DECIMAL(12,2) NULL,
    deptno INT UNSIGNED NOT NULL,
    photo_path VARCHAR(255) NULL,
    CONSTRAINT employee_department FOREIGN KEY (deptno) REFERENCES departments (deptno),
    CONSTRAINT employee_manager FOREIGN KEY (mgr) REFERENCES employees (empno)
) ENGINE=InnoDB;
