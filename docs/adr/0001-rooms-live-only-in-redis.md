# Rooms and their History live only in Redis

Rooms are short-lived: they close when their Lifetime runs out or their last Member leaves, and they never reopen. So we keep everything about a Room (its Members, places, History and Lifetime) in Redis and delete it when the Room closes. Nothing goes to Postgres, even though `laravel-rust` is set up with `database-postgres`. Storing Rooms in a database would mean writing CRUD and cleanup code for data that's gone within minutes, and it teaches nothing about scaling across nodes, which is the point of the project.

## Consequences

- History can't be read once a Room closes. If anyone ever needs a record of a Room after it ends (moderation, analytics), that's a new decision. It isn't something to quietly add.
- Losing Redis loses every open Room. That's acceptable because Rooms last only minutes.
