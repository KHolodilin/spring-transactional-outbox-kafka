#### Problem statement

{problem}

**PIT change:** `{description}`

**Source:** `{module}` · {links}

#### Proposed solution

{action} {check}

#### Acceptance criteria

- [ ] The test reaches the linked code and checks the expected behavior.
- [ ] The module's tests pass without changing production behavior.
- [ ] PIT reports `KILLED` for each targeted mutation, or the PR explains why a remaining change is equivalent.

#### Verification

From the repository root with Java 21 and Maven 3.9+, run the tests and install dependencies, then run PIT for `{module}` only. `order-service-reactive` and `notification-stub-reactive` also need Docker for Testcontainers:

```sh
mvn -B -ntp -pl {module} -am clean install -DskipITs -Djacoco.skip=true
mvn -B -ntp -pl {module} -Ppitest -Djacoco.skip=true -DfailIfNoTests=true test org.pitest:pitest-maven:mutationCoverage
```

Check `{module}/target/pit-reports/index.html` for `{mutator}` at the linked lines.
