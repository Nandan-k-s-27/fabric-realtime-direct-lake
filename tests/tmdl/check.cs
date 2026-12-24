// Loads the semantic model with Microsoft's own TMDL parser, the one Fabric and Power BI use.
// Run: dotnet run tests/tmdl/check.cs
#:package Microsoft.AnalysisServices@19.120.4
#:property PublishAot=false

using Microsoft.AnalysisServices.Tabular;

var folder = args.Length > 0 ? args[0] : "fabric/sm_operations.SemanticModel/definition";
Database database;
try
{
    database = TmdlSerializer.DeserializeDatabaseFromFolder(folder);
}
catch (Exception error)
{
    Console.Error.WriteLine($"{folder} is not valid TMDL: {error.Message}");
    return 1;
}

var problems = database.Model.Validate().Errors;
foreach (var problem in problems)
    Console.Error.WriteLine(problem.Message);

// The report depends on this: any other mode could answer from the SQL endpoint, slowly and without an error.
foreach (var table in database.Model.Tables)
    foreach (var partition in table.Partitions)
    {
        var expected = table.Name.StartsWith("Live ") ? ModeType.DirectQuery : ModeType.DirectLake;
        if (partition.Mode == expected) continue;
        Console.Error.WriteLine($"{table.Name} uses {partition.Mode}, expected {expected}");
        return 1;
    }

Console.WriteLine($"{database.Model.Tables.Count} tables, {database.Model.Relationships.Count} relationships, "
    + $"{database.Model.Tables.Sum(t => t.Measures.Count)} measures: valid");
return problems.Count == 0 ? 0 : 1;
