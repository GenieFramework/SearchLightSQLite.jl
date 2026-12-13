using Test
using SearchLight, SearchLightSQLite

mutable struct Book <: AbstractModel
  id::DbId
  title::String
end
Book(; id = DbId(), title = "") = Book(id, title)

mutable struct Tag <: AbstractModel
  id::DbId
  name::String
end
Tag(; id = DbId(), name = "") = Tag(id, name)

SearchLight.connect(Dict{String,Any}())

@testset "SearchLightSQLite" begin
  @testset "save! updates a persisted model" begin
    SearchLight.query("CREATE TABLE books (id INTEGER PRIMARY KEY, title TEXT)")

    b = save!(Book(title = "Draft"))
    @test b.id.value isa Integer

    found = findone(Book, id = b.id.value)
    found.title = "Final"
    updated = save!(found)

    @test updated.id == b.id
    @test findone(Book, id = b.id.value).title == "Final"
    @test count(Book) == 1
  end

  @testset "save! updates a model with a text primary key" begin
    SearchLight.query("CREATE TABLE tags (id TEXT PRIMARY KEY, name TEXT)")
    SearchLight.query("INSERT INTO tags (id, name) VALUES ('julia', 'Julia')")

    t = findone(Tag, id = "julia")
    t.name = "The Julia Language"
    save!(t)

    @test findone(Tag, id = "julia").name == "The Julia Language"
  end
end
