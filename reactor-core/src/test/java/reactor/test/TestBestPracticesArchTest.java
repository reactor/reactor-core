/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.test;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaAnnotation;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.methods;

/**
 * @author Simon Baslé
 */
public class TestBestPracticesArchTest {

	static JavaClasses TEST_CLASSES = new ClassFileImporter()
		.withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_JARS)
		.withImportOption(location -> !ImportOption.Predefined.DO_NOT_INCLUDE_TESTS.includes(location))
		.importPackages("reactor");

	@Test
	void parameterizedTestsIncludeDisplayNameInPattern() {
		DescribedPredicate<JavaAnnotation<?>> parameterizedTestWithDisplayName =
			DescribedPredicate.describe("ParameterizedTest with {displayName}, or perhaps consider @ParameterizedTestWithName instead",
				javaAnnotation -> {
					if (!javaAnnotation.getRawType().isAssignableFrom(ParameterizedTest.class)) {
						return false;
					}
					return javaAnnotation.get("name").map(String::valueOf).orElse("NOPE")
						.contains(ParameterizedTest.DISPLAY_NAME_PLACEHOLDER);
				});

		methods()
			.that().areAnnotatedWith(ParameterizedTest.class)
			.should().beAnnotatedWith(parameterizedTestWithDisplayName)
			.check(TEST_CLASSES);
	}
}
