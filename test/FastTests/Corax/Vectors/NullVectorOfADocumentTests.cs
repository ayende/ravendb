using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Vector;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax.Vectors;

// A document whose vector field holds a null among its vectors stores no hash for the null one.
public class NullVectorOfADocumentTests(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task SimilarProductsMustBeFoundWhenAParagraphOfTheProductHasNoEmbeddingYet(Options options)
    {
        using var store = GetDocumentStore(options);
        await StoreProducts(store);

        using (var session = store.OpenAsyncSession())
        {
            var similar = await session.Query<Products_ByParagraphEmbeddings.Entry, Products_ByParagraphEmbeddings>()
                .VectorSearch(x => x.WithField(e => e.Paragraphs), v => v.ForDocument("products/1"), minimumSimilarity: 0.8f)
                .OfType<Product>()
                .ToListAsync();

            Assert.Equal(["products/1", "products/2"], similar.Select(p => p.Id).Order());
        }
    }

    // A filter under the scanning threshold makes Corax read the vectors of every document of the filter.
    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public async Task FilteredSearchMustFindAProductWithAParagraphThatHasNoEmbeddingYet(Options options)
    {
        using var store = GetDocumentStore(options);
        await StoreProducts(store);

        using (var session = store.OpenAsyncSession())
        {
            var found = await session.Query<Products_ByParagraphEmbeddings.Entry, Products_ByParagraphEmbeddings>()
                .Where(x => x.Name == "Espresso machine")
                .VectorSearch(x => x.WithField(e => e.Paragraphs), v => v.ByEmbedding([1f, 0f, 0f, 0f]), minimumSimilarity: 0.8f)
                .OfType<Product>()
                .ToListAsync();

            Assert.Equal(["products/1"], found.Select(p => p.Id));
        }
    }

    private async Task StoreProducts(IDocumentStore store)
    {
        using (var session = store.OpenAsyncSession())
        {
            // The last paragraph of products/1 is not embedded yet.
            await session.StoreAsync(new Product { Name = "Espresso machine", ParagraphEmbeddings = [[1f, 0f, 0f, 0f], [0.9f, 0.1f, 0f, 0f], null] }, "products/1");
            await session.StoreAsync(new Product { Name = "Espresso machine with grinder", ParagraphEmbeddings = [[1f, 0.1f, 0f, 0f]] }, "products/2");
            await session.StoreAsync(new Product { Name = "Cookbook", ParagraphEmbeddings = [[0f, 0f, 1f, 0f]] }, "products/3");
            await session.SaveChangesAsync();
        }

        await new Products_ByParagraphEmbeddings().ExecuteAsync(store);
        await Indexes.WaitForIndexingAsync(store);
    }

    private class Product
    {
        public string Id { get; set; }
        public string Name { get; set; }
        public float[][] ParagraphEmbeddings { get; set; }
    }

    private class Products_ByParagraphEmbeddings : AbstractIndexCreationTask<Product, Products_ByParagraphEmbeddings.Entry>
    {
        public class Entry
        {
            public object Paragraphs { get; set; }
            public string Name { get; set; }
        }

        public Products_ByParagraphEmbeddings()
        {
            Map = products => from p in products
                select new Entry { Paragraphs = CreateVector(p.ParagraphEmbeddings), Name = p.Name };

            VectorIndexes.Add(x => x.Paragraphs, new VectorOptions { SourceEmbeddingType = VectorEmbeddingType.Single, Dimensions = 4 });

            StoreAllFields(FieldStorage.Yes);
        }
    }
}
