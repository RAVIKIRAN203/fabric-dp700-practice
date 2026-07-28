[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "RegionBudget_DataDestination", IsNewTarget = true], Settings = [Kind = "Manual", AllowCreation = true, ColumnSettings = [Mappings = {[SourceColumnName = "Region", DestinationColumnName = "Region"], [SourceColumnName = "Budget", DestinationColumnName = "Budget"], [SourceColumnName = "BudgetBuffer", DestinationColumnName = "BudgetBuffer"]}], DynamicSchema = true, UpdateMethod = [Kind = "Replace"], TypeSettings = [Kind = "Table"]]]}]
shared RegionBudget = let
  Source = Table.FromRows(Json.Document(Binary.Decompress(Binary.FromText("i45W8ssvKslQ0lEyNQACpVidaKXg/FKwiLkpTMQ1sbgEKGAGURILAA==", BinaryEncoding.Base64), Compression.Deflate)), let _t = ((type nullable text) meta [Serialized.Text = true]) in type table [Region = _t, Budget = _t]),
  #"Changed column type" = Table.TransformColumnTypes(Source, {{"Region", type text}, {"Budget", Int64.Type}}),
  Custom = #"Changed column type",
  #"Added custom" = Table.AddColumn(Custom, "BudgetBuffer", each [Budget] * 1.1),
  #"Changed column type 1" = Table.TransformColumnTypes(#"Added custom", {{"BudgetBuffer", type number}})
in
  #"Changed column type 1";
shared RegionBudget_DataDestination = let
  Pattern = Lakehouse.Contents([CreateNavigationProperties = false, EnableFolding = false, HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true]),
  Navigation_1 = Pattern{[workspaceId = "e47855b6-d421-46f9-84dd-e57b53d3200e"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "c972cbc2-b63f-4b94-9359-414c194c976c"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "RegionBudget", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
