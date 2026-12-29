#[tokio::main]
async fn main() -> Result<(), reqwest::Error> {
    let reply = reqwest::get("http://127.0.0.1:8080/")
        .await?
        .text()
        .await?;

    println!("Server replied: {reply}");
    Ok(())
}