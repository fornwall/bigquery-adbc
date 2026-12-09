//! Runs a query and prints its result. Credentials come from Application Default Credentials (ADC):
//!
//! ```sh
//! cargo run --locked --example query -- my-project "SELECT 1 AS n"
//! ```

use std::env;
use std::error::Error;

use adbc_driver_bigquery::BigQueryDatabase;

#[allow(clippy::print_stdout, reason = "printing the result is the example")]
fn main() -> Result<(), Box<dyn Error>> {
    let mut args = env::args().skip(1);
    let (Some(project), Some(sql), None) = (args.next(), args.next(), args.next()) else {
        return Err("usage: query PROJECT SQL".into());
    };

    let connection = BigQueryDatabase::builder().project(&project).open()?.connect()?;
    for batch in connection.query(&sql)? {
        println!("{:?}", batch?.columns());
    }
    Ok(())
}
