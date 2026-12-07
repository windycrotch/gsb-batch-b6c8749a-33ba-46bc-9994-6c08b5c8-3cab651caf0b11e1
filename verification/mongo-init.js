// Initializes the MongoDB user used by the host-run blog_service in the
// verification stack. The goserve mongo client builds a URI of the form
//   mongodb://<user>:<pwd>@<host>:<port>/<DB_NAME>
// without an authSource parameter, so credentials must exist IN the target
// database (the same pattern as blog_service/.setup/blog-init-mongo.js).
db = db.getSiblingDB('blog_e2e');
db.createUser({
  user: 'blog_e2e_user',
  pwd: 'changeit',
  roles: [{ role: 'readWrite', db: 'blog_e2e' }],
});
