package example.orders;

/** System properties set from Gradle properties to select an intentional regression. */
final class SampleFlags {

  static final String N_PLUS_ONE = "sample.nPlusOne";
  static final String MISSING_INDEX = "sample.missingIndex";
  static final String EXTRA_QUERY = "sample.extraQuery";
  static final String EXTRA_WRITE = "sample.extraWrite";

  private SampleFlags() {}

  static boolean isSet(String property) {
    return Boolean.parseBoolean(System.getProperty(property, "false"));
  }
}
