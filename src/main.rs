use actix_cors::Cors;
use actix_web::{middleware::Logger, web, App, HttpResponse, HttpServer};
use actix_web::http::{Method, header, StatusCode};
use futures::stream::TryStreamExt;
use mongodb::{bson::{doc, oid::ObjectId}, Client, Collection};
use serde::{Deserialize, Serialize};
use std::env;
use std::fmt;

// -------------------- Data models --------------------

#[derive(Debug, Serialize, Deserialize, Clone)]
struct JournalEntry {
    #[serde(rename = "_id")]
    id: ObjectId,
    title: String,
    content: String,
}

#[derive(Debug, Serialize)]
struct JournalEntryResponse {
    id: String,
    title: String,
    content: String,
}

impl From<JournalEntry> for JournalEntryResponse {
    fn from(e: JournalEntry) -> Self {
        Self {
            id: e.id.to_hex(),
            title: e.title,
            content: e.content,
        }
    }
}

#[derive(Debug, Deserialize)]
struct CreateEntry {
    title: String,
    content: String,
}

#[derive(Debug, Deserialize)]
struct UpdateEntry {
    title: Option<String>,
    content: Option<String>,
}

// -------------------- Error type --------------------

#[derive(Debug)]
struct AppError {
    status_code: StatusCode,
    message: String,
}

impl AppError {
    fn new(status_code: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status_code,
            message: message.into(),
        }
    }
    fn bad_request(msg: &str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, msg)
    }
    fn not_found(msg: &str) -> Self {
        Self::new(StatusCode::NOT_FOUND, msg)
    }
    fn internal(msg: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, msg)
    }
    fn db<E: fmt::Display>(e: E) -> Self {
        Self::internal(format!("DB error: {}", e))
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl actix_web::ResponseError for AppError {
    fn status_code(&self) -> StatusCode {
        self.status_code
    }

    fn error_response(&self) -> HttpResponse {
        HttpResponse::build(self.status_code()).json(
            serde_json::json!({
                "error": self.message
            }),
        )
    }
}

// -------------------- Handlers --------------------

async fn create_entry(
    collection: web::Data<Collection<JournalEntry>>,
    payload: web::Json<CreateEntry>,
) -> Result<HttpResponse, AppError> {
    let new_doc = JournalEntry {
        id: ObjectId::new(),
        title: payload.title.clone(),
        content: payload.content.clone(),
    };

    collection
        .insert_one(new_doc.clone(), None)
        .await
        .map_err(AppError::db)?;

    Ok(HttpResponse::Created()
        .insert_header((header::LOCATION, format!("/entries/{}", new_doc.id.to_hex())))
        .json(JournalEntryResponse::from(new_doc)))
}

async fn get_all(
    collection: web::Data<Collection<JournalEntry>>,
) -> Result<HttpResponse, AppError> {
    let cursor = collection.find(None, None).await.map_err(AppError::db)?;
    let docs: Vec<JournalEntry> = cursor.try_collect().await.map_err(AppError::db)?;
    let resp: Vec<JournalEntryResponse> = docs.into_iter().map(JournalEntryResponse::from).collect();
    Ok(HttpResponse::Ok().json(resp))
}

async fn get_by_id(
    collection: web::Data<Collection<JournalEntry>>,
    path: web::Path<String>,
) -> Result<HttpResponse, AppError> {
    let oid = ObjectId::parse_str(&*path).map_err(|_| AppError::bad_request("Invalid id"))?;
    let filter = doc! { "_id": oid };
    let found = collection.find_one(filter, None).await.map_err(AppError::db)?;
    match found {
        Some(doc) => Ok(HttpResponse::Ok().json(JournalEntryResponse::from(doc))),
        None => Err(AppError::not_found("Entry not found")),
    }
}

async fn head_entry(
    collection: web::Data<Collection<JournalEntry>>,
    path: web::Path<String>,
) -> Result<HttpResponse, AppError> {
    let oid = ObjectId::parse_str(&*path).map_err(|_| AppError::bad_request("Invalid id"))?;
    let filter = doc! { "_id": oid };
    let found = collection.find_one(filter, None).await.map_err(AppError::db)?;
    match found {
        Some(_) => Ok(HttpResponse::Ok().finish()),
        None => Err(AppError::not_found("Entry not found")),
    }
}

async fn replace_entry(
    collection: web::Data<Collection<JournalEntry>>,
    path: web::Path<String>,
    payload: web::Json<CreateEntry>,
) -> Result<HttpResponse, AppError> {
    let oid = ObjectId::parse_str(&*path).map_err(|_| AppError::bad_request("Invalid id"))?;
    let filter = doc! { "_id": oid };

    let new_doc = doc! {
        "title": &payload.title,
        "content": &payload.content
    };

    let update = doc! { "$set": new_doc };
    let result = collection.update_one(filter.clone(), update, None).await.map_err(AppError::db)?;

    if result.matched_count == 0 {
        return Err(AppError::not_found("Entry not found"));
    }

    let updated = collection.find_one(filter, None).await.map_err(AppError::db)?
        .ok_or_else(|| AppError::not_found("Entry not found after update"))?;

    Ok(HttpResponse::Ok().json(JournalEntryResponse::from(updated)))
}

async fn patch_entry(
    collection: web::Data<Collection<JournalEntry>>,
    path: web::Path<String>,
    payload: web::Json<UpdateEntry>,
) -> Result<HttpResponse, AppError> {
    let oid = ObjectId::parse_str(&*path).map_err(|_| AppError::bad_request("Invalid id"))?;
    let filter = doc! { "_id": oid };

    let mut set_doc = doc! {};
    if let Some(title) = &payload.title {
        set_doc.insert("title", title);
    }
    if let Some(content) = &payload.content {
        set_doc.insert("content", content);
    }

    if set_doc.is_empty() {
        return Err(AppError::bad_request("No fields provided for update"));
    }

    let update = doc! { "$set": set_doc };
    let result = collection.update_one(filter.clone(), update, None).await.map_err(AppError::db)?;

    if result.matched_count == 0 {
        return Err(AppError::not_found("Entry not found"));
    }

    let updated = collection.find_one(filter, None).await.map_err(AppError::db)?
        .ok_or_else(|| AppError::not_found("Entry not found after update"))?;

    Ok(HttpResponse::Ok().json(JournalEntryResponse::from(updated)))
}

async fn delete_entry(
    collection: web::Data<Collection<JournalEntry>>,
    path: web::Path<String>,
) -> Result<HttpResponse, AppError> {
    let oid = ObjectId::parse_str(&*path).map_err(|_| AppError::bad_request("Invalid id"))?;
    let filter = doc! { "_id": oid };

    let result = collection.delete_one(filter, None).await.map_err(AppError::db)?;
    if result.deleted_count == 0 {
        return Err(AppError::not_found("Entry not found"));
    }
    Ok(HttpResponse::NoContent().finish())
}

// -------------------- Main --------------------

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    env_logger::init();

    let mongo_uri = env::var("MONGODB_URI").unwrap_or_else(|_| "mongodb://localhost:27017".into());
    let mongo_db = env::var("MONGODB_DB").unwrap_or_else(|_| "journalApp".into());
    let bind_addr = env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".into());

    println!("Connecting to MongoDB at {}", mongo_uri);

    let client = Client::with_uri_str(&mongo_uri)
        .await
        .expect("Failed to connect to MongoDB");
    let db = client.database(&mongo_db);
    let collection: Collection<JournalEntry> = db.collection("entries");

    let data = web::Data::new(collection);

    HttpServer::new(move || {
        App::new()
            .wrap(Logger::default())
            .wrap(Cors::permissive())
            .app_data(data.clone())
            .service(
                web::scope("/entries")
                    .route("", web::get().to(get_all))
                    .route("", web::post().to(create_entry))
                    .route("", web::route().method(Method::OPTIONS).to(|| async {
                        HttpResponse::Ok()
                            .append_header(("Allow", "GET,POST,OPTIONS"))
                            .finish()
                    }))
                    .route("/{id}", web::get().to(get_by_id))
                    .route("/{id}", web::put().to(replace_entry))
                    .route("/{id}", web::patch().to(patch_entry))
                    .route("/{id}", web::delete().to(delete_entry))
                    .route("/{id}", web::head().to(head_entry))
                    .route("/{id}", web::route().method(Method::OPTIONS).to(|| async {
                        HttpResponse::Ok()
                            .append_header(("Allow", "GET,HEAD,PUT,PATCH,DELETE,OPTIONS"))
                            .finish()
                    })),
            )
    })
        .bind(&bind_addr)?
        .run()
        .await
}
