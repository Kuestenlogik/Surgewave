namespace Kuestenlogik.Surgewave.Plugins.Tests.Packaging;

/// <summary>
/// Serialises the tests that mutate SurgewaveDataRoot's process-wide state, so a
/// parallel test cannot observe another's environment variables. It stays serial (#331): what these tests are about is
/// the process's environment, and there is one of it.
/// </summary>
[CollectionDefinition("SurgewaveDataRoot", DisableParallelization = true)]
public sealed class SurgewaveDataRootCollection;
