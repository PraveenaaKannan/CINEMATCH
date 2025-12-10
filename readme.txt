🌐 CINEMATCH – Movie Recommendation Website

A full-stack movie recommendation platform combining Content-Based Filtering for new users and Collaborative Filtering (ALS) for returning users, built using Apache Spark + Flask + HTML/CSS.

🎬 1. Introduction

CINEMATCH is a web-based intelligent movie recommendation system that solves:

❗ Cold start problem for new users

🎯 Personalized recommendations for returning users

⚡ Fast large-scale processing using Spark

📊 Visualization of ratings and predictions

The system enhances user experience through a seamless UI + intelligent backend.

🧠 2. Combined System Logic + Website Modules

Below is the END-TO-END COMBINED FLOW of how your website works.

🌟 3. Website User Flow (FULL COMBINED VERSION)
HOME PAGE
   |
   ├── New User →
   |        ├── Preference Form (Genre + Language)
   |        ├── Get Top 10 Movies (CBF)
   |        ├── Rate Movies UI
   |        ├── Save Ratings (CSV)
   |        ├── Recommend More Movies (CBF)
   |        └── Chart Display (Matplotlib)
   |
   └── Returning User →
            ├── Login with User ID
            ├── Check Rating Count
            ├── If enough data → ALS Model
            |         ├── Predict Ratings
            |         ├── Filter Unseen Movies
            |         └── Show Top 10 Recommendations
            ├── If insufficient data → Top Unwatched Movies
            └── Chart Display

🧩 4. Modules (UI + Logic Combined)
🔹 Module 1: Home Page (UI)
UI:

Two buttons:

New User

Returning User

Logic:

Routes user to appropriate workflow.

🔹 Module 2: New User Registration Module
✨ UI:

Form to enter:

User ID

Favorite genres (comma-separated)

Favorite languages (comma-separated)

🧠 Backend Logic (Content-Based Filtering):

Parse input → normalize genres & languages.

Filter movies from dataset:

lang_cond = F.lower(F.col("Language")).isin(...)
genre_cond = F.lower(F.col("Genre")).contains(...)


Select Top 10 movies sorted by:

Rating

Year

Display movies on Rate Movies Page.

🔹 Module 3: Movie Rating Module
✨ UI:

List of 10 movies

Dropdown/slider to rate (1–5)

🧠 Logic:

Store all 10 ratings into movies_user_ratings.csv.

Append to existing ratings using:

updated = ratings_df.unionByName(newDF)
save_ratings(updated)

🔹 Module 4: New User Recommendations Module
✨ UI:

Movie Cards (10 movies)

Poster (optional)

Rating, Genre, Language

A bar chart showing average ratings

🧠 Logic: Content-Based Filtering

Uses same genre/language conditions:

rec_candidates = movies_full.where(lang_cond & genre_cond)


Excludes movies user just rated.

🔹 Module 5: Returning User Login Module
✨ UI:

Simple User ID input

“Proceed” button

🧠 Logic:

Check if user has rated anything:

user_count = ratings_df.where(F.col("user_id") == user_id).count()


If no ratings → prompt to register.

🔹 Module 6: Returning User Recommendation Module
✨ UI:

Movie cards

Predicted ratings

Genre + Language

Chart comparing:

Predicted rating

Average rating

🧠 Backend Logic (ALS Model):

Convert user IDs & movie IDs → integer indices

Prepare ratings for Spark ML ALS:

als = ALS(
    userCol="userIndex",
    itemCol="movie_id",
    ratingCol="rating",
    rank=20,
    maxIter=12,
    regParam=0.08,
    coldStartStrategy="drop"
)


Train model with:

model = als.fit(ratings_ml)


Generate recommendations:

model.recommendForUserSubset(users_df, 20)


Filter:

Only unseen movies

Sort by predicted rating

🏗️ 5. Technology Stack (Website + Logic)
Layer	Technology
Frontend UI	HTML, CSS, Bootstrap, JS
Backend API	Flask (Python)
Recommendation Engine	PySpark (ALS + CBF)
Database	CSV files (can upgrade later)
Visualization	Matplotlib
Deployment	Local / Render / Railway / AWS
🧱 6. Full System Architecture (Combined)
          ┌──────────────────────────────┐
          │         Web Frontend         │
          │  HTML | CSS | JS | Bootstrap │
          └──────────────┬──────────────┘
                         |
                         v
             ┌───────────────────────┐
             │      Flask Backend    │
             └──────────┬────────────┘
                        |
                        v
        ┌────────────────────────────────────────┐
        │        Spark Recommendation Engine      │
        │   - Content-Based Filtering (CBF)       │
        │   - Collaborative Filtering (ALS)       │
        └──────────────────┬─────────────────────┘
                           |
                           v
                    ┌───────────────┐
                    │     CSV Files  │
                    │ movies.csv     │
                    │ ratings.csv    │
                    └───────────────┘

📂 7. Website Folder Structure
📁 CinematchWeb
 ├── app.py
 ├── spark_engine/
 │     ├── cbf.py
 │     ├── als_recommender.py
 │     ├── utils.py
 ├── templates/
 │     ├── index.html
 │     ├── new_user.html
 │     ├── rate_movies.html
 │     ├── recommendations.html
 │     ├── returning_user.html
 ├── static/
 │     ├── css/
 │     ├── chart_images/
 ├── movies_full_dataset.csv
 ├── movies_user_ratings.csv
 ├── README.md

🎯 8. Final Outcome
Users get:

Smart, real-time recommendations

Interactive UI

Personalized suggestions

Visual rating insights

You deliver:

✔ A complete web product
✔ With full ML logic
✔ Clean frontend + backend integration
✔ Powerful Spark engine