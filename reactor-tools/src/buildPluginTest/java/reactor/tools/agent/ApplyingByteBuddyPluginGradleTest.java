/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.tools.agent;

import java.io.File;

import org.gradle.testkit.runner.BuildResult;
import org.gradle.testkit.runner.BuildTask;
import org.gradle.testkit.runner.GradleRunner;
import org.gradle.testkit.runner.TaskOutcome;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * @author Simon Baslé
 */
class ApplyingByteBuddyPluginGradleTest {

	static File testProjectDir;

	@BeforeEach
	void setup() {
		String testProjectPath = System.getProperty("mock-gradle-dir");
		assertNotNull(testProjectPath, "Cannot find testProjectPath, set or verify -Dmock-gradle-dir");
		testProjectDir = new File(testProjectPath);
		assertTrue(testProjectDir.exists() && testProjectDir.isDirectory(), "testProjectDir not created correctly");
	}

	@Test
	void applyingByteBuddyPluginDuringGradleBuild() {
		BuildResult result = GradleRunner.create()
			.withProjectDir(testProjectDir)
			.withDebug(true)
			.withArguments("test", "--info", "--stacktrace")
			.build();

		//the test task in reactor-tools/src/buildPluginTest/resources/mock-gradle/src/test/java/demo/SomeClassTest.java
		//checks that applying the reactor-tool ByteBuddy plugin in Gradle instruments prod code but not test code.

		assertTrue(result.getOutput().contains("test"));
		final BuildTask task = result.task(":test");
		assertNotNull(task);
		assertEquals(TaskOutcome.SUCCESS, task.getOutcome());
	}
}
