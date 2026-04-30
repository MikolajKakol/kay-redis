use clap::Parser;

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
pub struct PassedArgs {
    /// port to listen on
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,
    /// for replica usage an address of master
    #[arg(long)]
    pub replicaof: Option<String>,
    #[arg(long)]
    pub dir: Option<String>,
    #[arg(long)]
    pub dbfilename: Option<String>,
}
