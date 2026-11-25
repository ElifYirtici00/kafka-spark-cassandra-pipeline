SELECT employee.ename AS employee_name,
       manager.ename AS manager_name,
       employee.sal AS salary,
       employee.comm AS commission,
       department.dname AS department_name,
       employee.photo_path
FROM employees AS employee
JOIN departments AS department ON department.deptno = employee.deptno
LEFT JOIN employees AS manager ON manager.empno = employee.mgr
ORDER BY employee.empno;
