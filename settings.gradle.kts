rootProject.name = "fortis"
include("storage-engine")
include("kv-engine")
include("graph-engine")
include("query-engine")
include("io")
include("raft")
include("server")
include("backup")
include("benchmark")

dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        mavenCentral()
    }
}
