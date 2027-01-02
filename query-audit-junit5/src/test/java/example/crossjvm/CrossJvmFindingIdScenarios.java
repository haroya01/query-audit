package example.crossjvm;

import io.queryaudit.junit5.BooleanOverride;
import io.queryaudit.junit5.QueryAudit;
import io.queryaudit.junit5.integration.TestDataSourceConfig;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Audited scenarios executed in fresh JVMs by {@link CrossJvmFindingIdStabilityTest}. Each test is
 * expected to fail its audit with an N+1 finding so the JSON report carries its finding ID.
 */
@SpringBootTest(classes = {CrossJvmTestApplication.class, TestDataSourceConfig.class})
@QueryAudit(autoOpenReport = BooleanOverride.FALSE)
@EnabledIfSystemProperty(named = CrossJvmFindingIdLauncher.ENABLED, matches = "true")
class CrossJvmFindingIdScenarios {

  @Autowired DepartmentRepository departmentRepository;
  @Autowired EmployeeRepository employeeRepository;
  @Autowired PlatformTransactionManager transactionManager;

  @BeforeEach
  void seed() {
    for (int i = 0; i < 5; i++) {
      Department department = departmentRepository.save(new Department("Department " + i));
      for (int j = 0; j < 3; j++) {
        employeeRepository.save(new Employee("Employee " + i + j, department));
      }
    }
  }

  @AfterEach
  void cleanUp() {
    employeeRepository.deleteAllInBatch();
    departmentRepository.deleteAllInBatch();
  }

  @Test
  void lazyManyToOneInLoop() {
    inTransaction(
        () -> {
          for (Employee employee : employeeRepository.findAll()) {
            employee.getDepartment().getName();
          }
        });
  }

  @Test
  void lazyCollectionInLoop() {
    inTransaction(
        () -> departmentRepository.findAll().forEach(department -> department.getEmployees().size()));
  }

  @Test
  void streamLambdaLoadsLazyAssociation() {
    inTransaction(
        () ->
            employeeRepository.findAll().stream()
                .map(employee -> employee.getDepartment().getName())
                .toList());
  }

  private void inTransaction(Runnable work) {
    new TransactionTemplate(transactionManager).executeWithoutResult(status -> work.run());
  }
}
