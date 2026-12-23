using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using FastTests;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Server.Config;
using Raven.Server.Documents.Indexes;
using SlowTests.Core.Utils.Entities;
using SlowTests.Core.Utils.Indexes;
using Tests.Infrastructure;
using Xunit;

using Company = SlowTests.Core.Utils.Entities.Company;
using Employee = SlowTests.Core.Utils.Entities.Employee;
using Post = SlowTests.Core.Utils.Entities.Post;
using PostContent = SlowTests.Core.Utils.Entities.PostContent;

namespace SlowTests.Core.Indexing
{
    public class ReferencedDocuments : RavenTestBase
    {
        public ReferencedDocuments(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Indexes | RavenTestCategory.Querying)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.All)]
        public void CanUseLoadDocumentToIndexReferencedDocs(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var postsByContent = new Posts_ByContent_Sharding();
                postsByContent.Execute(store);

                var companiesWithEmployees = new Companies_WithReferencedEmployees();
                companiesWithEmployees.Execute(store);

                using (var session = store.OpenSession())
                {
                    for (int i = 0; i < 10; i++)
                    {
                        var postId = "posts/" + i;

                        session.Store(new Post
                        {
                            Id = $"{postId}"
                        });

                        session.Store(new PostContent
                        {
                            Id = "posts/" + i + $"/content${postId}",
                            Text = i % 2 == 0 ? "HTML 5" : "Javascript"
                        });

                        session.Store(new Employee
                        {
                            Id = "employees/" + i,
                            LastName = "Last Name " + i
                        });
                    }

                    session.Store(new Company { EmployeesIds = new List<string>() { "employees/1", "employees/2", "employees/3" } });
                    session.SaveChanges();
                    Indexes.WaitForIndexing(store);

                    var html5PostsQuery = session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", "HTML 5");
                    var javascriptPostsQuery = session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", "Javascript");

                    Assert.Equal(5, html5PostsQuery.ToList().Count);
                    Assert.Equal(5, javascriptPostsQuery.ToList().Count);


                    var companies = session.Advanced.DocumentQuery<Company>(companiesWithEmployees.IndexName)
                        .ToArray();

                    Assert.Equal(1, companies.Length);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
        public void BasicLoadDocumentsWithEnumerable(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                new Companies_ByEmployeeLastName().Execute(store);

                using (var session = store.OpenSession())
                {
                    var employee1 = new Employee { LastName = "Doe" };
                    var employee2 = new Employee { LastName = "Gates" };

                    session.Store(employee1);
                    session.Store(employee2);

                    var company = new Company
                    {
                        Name = "HR",
                        EmployeesIds = new List<string>
                        {
                            employee1.Id,
                            employee2.Id
                        }
                    };

                    session.Store(company);

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    var companies = session.Query<Companies_ByEmployeeLastName.Result, Companies_ByEmployeeLastName>()
                        .Where(x => x.LastName == "Gates")
                        .OfType<Company>()
                        .ToList();

                    Assert.Equal(1, companies.Count);
                    Assert.Equal("HR", companies[0].Name);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
        public void BasicLoadDocuments(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                new Users_ByCity().Execute(store);

                using (var session = store.OpenSession())
                {
                    var address1 = new Address { City = "New York" };
                    var address2 = new Address { City = "Warsaw" };

                    session.Store(address1);
                    session.Store(address2);

                    var user1 = new User
                    {
                        LastName = "Doe",
                        AddressId = address1.Id
                    };

                    var user2 = new User
                    {
                        LastName = "Nowak",
                        AddressId = address2.Id
                    };

                    session.Store(user1);
                    session.Store(user2);

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    var users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == "New York")
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(1, users.Count);
                    Assert.Equal("Doe", users[0].LastName);

                    var count = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Count();

                    Assert.Equal(2, count);
                }

                using (var session = store.OpenSession())
                {
                    var address = session.Load<Address>("addresses/1-A");
                    address.City = "Barcelona";

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    var users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == "New York")
                        .OfType<User>()
                        .ToList();
                    var address = session.Load<Address>("addresses/1-A");
                    Assert.Equal(0, users.Count);
                    
                    Indexes.WaitForIndexing(store);
                    users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == "Barcelona")
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(1, users.Count);
                    Assert.Equal("Doe", users[0].LastName);
                }

                using (var session = store.OpenSession())
                {
                    session.Delete("addresses/1-A");

                    session.SaveChanges();
                }
                
                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    // address from LoadDocument will be null so the City value will not get into index
                    // we cannot expect to return any users here in that case
                    var users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == null)
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(0, users.Count);
                }

                using (var session = store.OpenSession())
                {
                    var user1 = session.Load<User>("users/1-A");
                    user1.AddressId = "addresses/2-A";

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

          //      WaitForUserToContinueTheTest(store);
                using (var session = store.OpenSession())
                {
                    var users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == "Warsaw")
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(2, users.Count);
                }

                using (var session = store.OpenSession())
                {
                    session.Delete("users/1-A");

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
        public void BasicLoadDocuments_Casing(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                store.Maintenance.Send(new PutIndexesOperation(new[] {new IndexDefinition
                {
                    Maps =
                    {
                        @"from user in docs.Users
                               let address1 = LoadDocument(user.AddressId, ""addresses"")
                               let address2 = LoadDocument(user.AddressId, ""Addresses"")
                               select new
                               {
                                   City = address1.City
                               }"
                    },
                    Name = "Users/ByCity"
                }}));

                using (var session = store.OpenSession())
                {
                    var address1 = new Address { City = "New York" };
                    var address2 = new Address { City = "Warsaw" };

                    session.Store(address1);
                    session.Store(address2);

                    session.Advanced.GetMetadataFor(address2)[Constants.Documents.Metadata.Collection] = "addresses";

                    var user1 = new User
                    {
                        LastName = "Doe",
                        AddressId = address1.Id
                    };

                    var user2 = new User
                    {
                        LastName = "Nowak",
                        AddressId = address2.Id
                    };

                    session.Store(user1);
                    session.Store(user2);

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    var users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == "New York")
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(1, users.Count);
                    Assert.Equal("Doe", users[0].LastName);

                    var count = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Count();

                    Assert.Equal(2, count);
                }

                using (var session = store.OpenSession())
                {
                    var address = session.Load<Address>("addresses/1-A");
                    address.City = "Barcelona";

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    var users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == "New York")
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(0, users.Count);

                    users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == "Barcelona")
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(1, users.Count);
                    Assert.Equal("Doe", users[0].LastName);
                }

                using (var session = store.OpenSession())
                {
                    session.Delete("addresses/1-A");

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    // address from LoadDocument will be null so the City value will not get into index
                    // we cannot expect to return any users here in that case
                    var users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == null)
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(0, users.Count);
                }

                using (var session = store.OpenSession())
                {
                    var user1 = session.Load<User>("users/1-A");
                    user1.AddressId = "addresses/2-A";

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                {
                    var users = session.Query<Users_ByCity.Result, Users_ByCity>()
                        .Where(x => x.City == "Warsaw")
                        .OfType<User>()
                        .ToList();

                    Assert.Equal(2, users.Count);
                }

                using (var session = store.OpenSession())
                {
                    session.Delete("users/1-A");

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
        public void ShouldReindexOnReferencedDocumentChange(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var postsByContent = new Posts_ByContent();
                postsByContent.Execute(store);

                using (var session = store.OpenSession())
                {
                    PostContent last = null;
                    for (int i = 0; i < 3; i++)
                    {
                        session.Store(new Post
                        {
                            Id = "posts/" + i
                        });

                        session.Store(last = new PostContent
                        {
                            Id = "posts/" + i + "/content",
                            Text = i % 2 == 0 ? "HTML 5" : "Javascript"
                        });
                    }

                    session.SaveChanges();
                    Indexes.WaitForIndexing(store);

                    Assert.Equal(2, session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", "HTML 5").ToList().Count);
                    Assert.Equal(1, session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", "Javascript").ToList().Count);

                    last.Text = "JSON"; // referenced document change

                    session.Store(last);

                    session.SaveChanges();
                    Indexes.WaitForIndexing(store);

                    Assert.Equal(1, session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", "HTML 5").ToList().Count);
                    Assert.Equal(1, session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", "Javascript").ToList().Count);
                    Assert.Equal(1, session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", "JSON").ToList().Count);

                    session.Delete(last); // referenced document delete

                    session.SaveChanges();
                    Indexes.WaitForIndexing(store);

                    Assert.Equal(0, session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", "JSON").ToList().Count);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All)]
        public void CanProceedWhenReferencedDocumentsAreMissing(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var postsByContent = new Posts_ByContent();
                postsByContent.Execute(store);

                using (var session = store.OpenSession())
                {
                    for (int i = 0; i < 10; i++)
                    {
                        session.Store(new Post
                        {
                            Id = "posts/" + i
                        });

                        if (i % 2 == 0)
                        {
                            session.Store(new PostContent
                            {
                                Id = "posts/" + i + "/content",
                                Text = "HTML 5"
                            });
                        }
                    }

                    session.SaveChanges();
                    Indexes.WaitForIndexing(store);

                    Assert.Equal(5, session.Advanced.DocumentQuery<Post>(postsByContent.IndexName).WhereEquals("Text", null).ToList().Count);
                }
            }
        }
        
        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenExplicitData]
        public async Task HandleReference_ShouldCompleteTheIndexing(RavenTestParameters config)
        {
            // https://issues.hibernatingrhinos.com/issue/RavenDB-14506
            const int batchSize = 128;

            using (var store = GetDocumentStore(new Options
            {
                ModifyDatabaseRecord = doc =>
                {
                    doc.Settings[RavenConfiguration.GetKey(x => x.Indexing.MapBatchSize)] = batchSize.ToString();
                    doc.Settings[RavenConfiguration.GetKey(x => x.Indexing.StaticIndexingEngineType)] = config.SearchEngine.ToString();
                    doc.Settings[RavenConfiguration.GetKey(x => x.Indexing.AutoIndexingEngineType)] = config.SearchEngine.ToString();
                }
            }))
            {
                var index = new Companies_ByEmployeeLastName();

                using (var session = store.OpenAsyncSession())
                {
                    var employees = Enumerable.Range(0, batchSize + 1)
                        .Select(i => new Employee {Id = $"Employees/{i}"})
                        .ToArray();

                    var company = new Company
                    {
                        Name = "HR",
                        EmployeesIds = employees.Select(e => e.Id).ToList()
                    };
                    await session.StoreAsync(company);
                    await session.SaveChangesAsync();

                    await index.ExecuteAsync(store);
                    await Indexes.WaitForIndexingAsync(store);

                    //Index disable
                    await store.Maintenance.SendAsync(new DisableIndexOperation(index.IndexName));

                    foreach (var employee in employees)
                    {
                        employee.FirstName = "Changed";
                        await session.StoreAsync(employee);
                    }
                    await session.SaveChangesAsync();

                    //Index enable
                    await store.Maintenance.SendAsync(new EnableIndexOperation(index.IndexName));
                    
                    //Assert
                    await Indexes.WaitForIndexingAsync(store, timeout: TimeSpan.FromSeconds(10));
                }
            }
        }
        
        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenExplicitData]
        public async Task HandleReferenceAndMapping_ShouldNotMissChangedReference(RavenTestParameters config)
        {
            // https://issues.hibernatingrhinos.com/issue/RavenDB-14506
            const int batchSize = 128;

            using (var store = GetDocumentStore(new Options
            {
                ModifyDatabaseRecord = doc =>
                {
                    doc.Settings[RavenConfiguration.GetKey(x => x.Indexing.MapBatchSize)] = batchSize.ToString();
                    doc.Settings[RavenConfiguration.GetKey(x => x.Indexing.StaticIndexingEngineType)] = config.SearchEngine.ToString();
                    doc.Settings[RavenConfiguration.GetKey(x => x.Indexing.AutoIndexingEngineType)] = config.SearchEngine.ToString();
                },
                ModifyDocumentStore = localStore =>
                {
                    localStore.Conventions = new Raven.Client.Documents.Conventions.DocumentConventions {MaxNumberOfRequestsPerSession = int.MaxValue};
                }
            }))
            {
                var index = new Companies_ByEmployeeLastName();

                using (var session = store.OpenAsyncSession())
                {
                    var list = Enumerable.Range(0, batchSize + 1)
                        .Select(i =>
                        {
                            var employeeId = $"Employees/{i}";
                            return (
                                    new Company{Id = $"Companies/{i}", EmployeesIds = new List<string>{employeeId}},
                                    new Employee {Id = employeeId}
                                );
                        })
                        .ToArray();

                    var (firstCompany, _) = list[0];
                    foreach (var (company, _) in list)
                    {
                        await session.StoreAsync(company);
                    }
                    await session.SaveChangesAsync();
                    
                    var newEmployee = new Employee{Id = $"Employees/{batchSize + 1}"};
                    firstCompany.EmployeesIds.Add(newEmployee.Id);
                    await session.StoreAsync(firstCompany);
                    await session.SaveChangesAsync();
                    
                    await index.ExecuteAsync(store);
                    await Indexes.WaitForIndexingAsync(store);
                    
                    //Index disable
                    await store.Maintenance.SendAsync(new DisableIndexOperation(index.IndexName));
                    foreach (var (_, employee) in list)
                    {
                        await session.StoreAsync(employee);
                    }
                    await session.SaveChangesAsync();

                    await session.StoreAsync(newEmployee);
                    await session.SaveChangesAsync();
                    
                    await session.StoreAsync(newEmployee);
                    await session.SaveChangesAsync();
                    await session.StoreAsync(new Company{EmployeesIds = new List<string>{newEmployee.Id}});
                    await session.SaveChangesAsync();

                    //Index enable
                    await store.Maintenance.SendAsync(new EnableIndexOperation(index.IndexName));
                    await Indexes.WaitForIndexingAsync(store);

                    //Assert
                    var queryResult = await session
                        .Query<Companies_ByEmployeeLastName.Result, Companies_ByEmployeeLastName>()
                        .OfType<Company>()
                        .ToArrayAsync();

                    Assert.Contains(queryResult, e => e.Id == $"Companies/{batchSize}");
                }
            }
        }

        public class Posts_ByContent_Sharding : AbstractIndexCreationTask<Post>
        {
            public Posts_ByContent_Sharding()
            {
                Map = posts => from post in posts
                    let body = LoadDocument<PostContent>(post.Id + $"/content${post.Id}")
                    select new
                    {
                        Text = body == null ? null : body.Text
                    };
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task NewIndex_ShouldMapTheDocumentsThatExistedOnItsCreationBeforeHandlingReferences(Options options)
        {
            const int mapBatchSize = 128; // the minimum allowed map batch size
            const int companiesCount = mapBatchSize * 3;
            const string employeeId = "employees/1";

            using (var store = GetDocumentStore(options))
            {
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new Employee { LastName = "Before" }, employeeId);

                    for (var i = 0; i < companiesCount; i++)
                        await session.StoreAsync(new Company { EmployeesIds = new List<string> { employeeId } }, $"companies/{i}");

                    await session.SaveChangesAsync();
                }

                // the index is created while indexing is stopped, so the test runs its batches one by one
                await store.Maintenance.SendAsync(new StopIndexingOperation());

                var index = new Companies_ByEmployeeLastName
                {
                    Configuration =
                    {
                        // the map needs several batches to reach the etag recorded on index creation
                        [RavenConfiguration.GetKey(x => x.Indexing.MapBatchSize)] = mapBatchSize.ToString()
                    }
                };
                await index.ExecuteAsync(store);

                using (var session = store.OpenAsyncSession())
                {
                    // the referenced document changes after the index was created, so its etag is above the one recorded on index creation
                    var employee = await session.LoadAsync<Employee>(employeeId);
                    employee.LastName = "After";
                    await session.SaveChangesAsync();
                }

                var database = await GetDatabase(store.Database);
                var indexInstance = database.IndexStore.GetIndex(index.IndexName);

                Assert.Equal(mapBatchSize, indexInstance.Configuration.MapBatchSize);

                var batches = new List<(long MapAttempts, long MapReferenceAttempts)>();
                bool moreWork;
                do
                {
                    var stats = new IndexingRunStats();
                    moreWork = indexInstance.DoIndexingWork(new IndexingStatsScope(stats), CancellationToken.None);
                    batches.Add((stats.MapAttempts, stats.MapReferenceAttempts));

                    Assert.True(batches.Count <= companiesCount * 4, $"the index didn't finish indexing after {batches.Count} batches");
                } while (moreWork);

                var batchesDescription = string.Join(", ", batches.Select((x, i) => $"batch {i}: map {x.MapAttempts}, references {x.MapReferenceAttempts}"));

                Assert.True(batches.Count(x => x.MapAttempts > 0) == companiesCount / mapBatchSize, $"the map should have needed {companiesCount / mapBatchSize} batches. {batchesDescription}");
                Assert.Equal(companiesCount, batches.Sum(x => x.MapAttempts));
                Assert.Equal(companiesCount, batches.Sum(x => x.MapReferenceAttempts));

                var lastMapBatch = batches.FindLastIndex(x => x.MapAttempts > 0);
                var firstReferencesBatch = batches.FindIndex(x => x.MapReferenceAttempts > 0);
                Assert.True(lastMapBatch < firstReferencesBatch, $"references were handled in batch {firstReferencesBatch} while the map finished only in batch {lastMapBatch}. {batchesDescription}");

                using (var session = store.OpenAsyncSession())
                {
                    var count = await session.Query<Companies_ByEmployeeLastName.Result, Companies_ByEmployeeLastName>()
                        .Where(x => x.LastName == "After")
                        .CountAsync();

                    Assert.Equal(companiesCount, count);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task DocumentIndexedBeforeItsReferencesWereHandled_ShouldBeReindexedWhenOneOfThemChanges(Options options)
        {
            const string documentId = "referencingDocuments/tested";

            using (var store = GetDocumentStore(options))
            {
                // the index is created while indexing is stopped, so the test runs its batches one by one
                await store.Maintenance.SendAsync(new StopIndexingOperation());

                var index = new ReferencingDocuments_ByLookupNames();
                await index.ExecuteAsync(store);

                var database = await GetDatabase(store.Database);
                var indexInstance = database.IndexStore.GetIndex(index.IndexName);

                // etags order: first lookup < second lookup < tested document
                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new Lookup { Name = "first" }, "lookups/first");
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new Lookup { Name = "second" }, "lookups/second");
                    await session.SaveChangesAsync();
                }

                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new ReferencingDocument { FirstLookupId = "lookups/first", SecondLookupId = "lookups/second" }, documentId);
                    await session.SaveChangesAsync();
                }

                // the document is indexed, the lookups weren't handled as references yet
                var stats = new IndexingRunStats();
                indexInstance.DoIndexingWork(new IndexingStatsScope(stats), CancellationToken.None);
                Assert.Equal(1, stats.MapAttempts);
                Assert.Equal(0, stats.MapReferenceAttempts);

                await ChangeLookupName(store, "lookups/second", "second changed");

                var batches = 0;
                while (indexInstance.DoIndexingWork(new IndexingStatsScope(new IndexingRunStats()), CancellationToken.None))
                    Assert.True(++batches <= 16, $"the index didn't finish indexing after {batches} batches");

                using (var session = store.OpenAsyncSession())
                {
                    var count = await session.Query<ReferencingDocuments_ByLookupNames.Result, ReferencingDocuments_ByLookupNames>()
                        .Where(x => x.SecondName == "second changed")
                        .CountAsync();

                    Assert.Equal(1, count);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task DocumentSkippedForOneChangedReference_ShouldBeReindexedForAnotherOneHandledInTheSameBatch(Options options)
        {
            const int mapBatchSize = 128; // the minimum allowed map batch size
            const int documentsOfBusyLookup = mapBatchSize + 16; // handling this reference needs two batches
            const string documentId = "referencingDocuments/tested";

            using (var store = GetDocumentStore(options))
            {
                // the index is created while indexing is stopped, so the test runs its batches one by one
                await store.Maintenance.SendAsync(new StopIndexingOperation());

                var index = new ReferencingDocuments_ByLookupNames
                {
                    Configuration =
                    {
                        [RavenConfiguration.GetKey(x => x.Indexing.MapBatchSize)] = mapBatchSize.ToString()
                    }
                };
                await index.ExecuteAsync(store);

                var database = await GetDatabase(store.Database);
                var indexInstance = database.IndexStore.GetIndex(index.IndexName);

                using (var session = store.OpenAsyncSession())
                {
                    await session.StoreAsync(new Lookup { Name = "busy" }, "lookups/busy");
                    await session.StoreAsync(new Lookup { Name = "first" }, "lookups/first");
                    await session.StoreAsync(new Lookup { Name = "second" }, "lookups/second");

                    for (var i = 0; i < documentsOfBusyLookup; i++)
                        await session.StoreAsync(new ReferencingDocument { FirstLookupId = "lookups/busy" }, $"referencingDocuments/{i}");

                    await session.StoreAsync(new ReferencingDocument { FirstLookupId = "lookups/first", SecondLookupId = "lookups/second" }, documentId);

                    await session.SaveChangesAsync();
                }

                RunIndexingBatches();

                // etags order: busy lookup < first lookup < tested document
                await ChangeLookupName(store, "lookups/busy", "busy changed");
                await ChangeLookupName(store, "lookups/first", "first changed");

                using (var session = store.OpenAsyncSession())
                {
                    var document = await session.LoadAsync<ReferencingDocument>(documentId);
                    document.Version++;
                    await session.SaveChangesAsync();
                }

                // references worker stops in the middle of the busy lookup, so the first lookup isn't handled yet
                // map worker indexes the tested document with the changed first lookup
                var stats = new IndexingRunStats();
                Assert.True(indexInstance.DoIndexingWork(new IndexingStatsScope(stats), CancellationToken.None));
                Assert.Equal(mapBatchSize, stats.MapReferenceAttempts);
                Assert.Equal(1, stats.MapAttempts);

                // changed after the tested document was indexed
                await ChangeLookupName(store, "lookups/second", "second changed");

                RunIndexingBatches();

                using (var session = store.OpenAsyncSession())
                {
                    var count = await session.Query<ReferencingDocuments_ByLookupNames.Result, ReferencingDocuments_ByLookupNames>()
                        .Where(x => x.FirstName == "first changed" && x.SecondName == "second changed")
                        .CountAsync();

                    Assert.Equal(1, count);
                }

                void RunIndexingBatches()
                {
                    var batches = 0;
                    while (indexInstance.DoIndexingWork(new IndexingStatsScope(new IndexingRunStats()), CancellationToken.None))
                        Assert.True(++batches <= 16, $"the index didn't finish indexing after {batches} batches");
                }
            }
        }

        private static async Task ChangeLookupName(IDocumentStore store, string id, string name)
        {
            using (var session = store.OpenAsyncSession())
            {
                var lookup = await session.LoadAsync<Lookup>(id);
                lookup.Name = name;
                await session.SaveChangesAsync();
            }
        }

        private class Lookup
        {
            public string Name { get; set; }
        }

        private class ReferencingDocument
        {
            public string FirstLookupId { get; set; }

            public string SecondLookupId { get; set; }

            public int Version { get; set; }
        }

        private class ReferencingDocuments_ByLookupNames : AbstractIndexCreationTask<ReferencingDocument>
        {
            public class Result
            {
                public string FirstName { get; set; }

                public string SecondName { get; set; }
            }

            public ReferencingDocuments_ByLookupNames()
            {
                Map = documents => from document in documents
                                   select new Result
                                   {
                                       FirstName = LoadDocument<Lookup>(document.FirstLookupId).Name,
                                       SecondName = LoadDocument<Lookup>(document.SecondLookupId).Name
                                   };
            }
        }
    }
}