using Test
using SearchLight, SearchLightSQLite

mutable struct Book <: AbstractModel
  id::DbId
  title::String
end
Book(; id = DbId(), title = "") = Book(id, title)

SearchLight.connect(Dict{String,Any}())

@testset "SearchLightSQLite" begin
  @testset "query logging follows config.log_queries" begin
    SearchLight.query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)")
    select_sql = "SELECT COUNT(*) AS n FROM books"
    insert_sql = SearchLight.to_store_sql(Book(title = "Draft"))
    insert_parts = split(insert_sql, SearchLightSQLite.SELECT_LAST_ID_QUERY_START)

    @test SearchLight.config.log_queries
    @test_logs (:info, select_sql) SearchLight.query(select_sql)
    @test_logs (:info, insert_parts[1]) (:info, string(SearchLightSQLite.SELECT_LAST_ID_QUERY_START, insert_parts[2])) SearchLight.query(insert_sql)

    try
      SearchLight.config.log_queries = false
      @test_logs SearchLight.query(select_sql)
      @test_logs SearchLight.query(insert_sql)
    finally
      SearchLight.config.log_queries = true
    end

    @test SearchLight.query(select_sql)[1, :n] == 2
  end
end
