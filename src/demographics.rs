use serde::{Deserialize, Serialize};

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Sex {
    #[serde(rename="male")]
    Male,
    #[serde(rename="female")]
    Female
}
#[derive(Debug, Copy, Clone, PartialEq, Serialize, Deserialize)]
pub struct Demographics {
    pub sex: Sex,
    pub age: f32,
    pub weight: f32,
    pub height: f32,
    pub waist_circumference: f32
}