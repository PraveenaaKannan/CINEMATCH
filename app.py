from flask import Flask, render_template, request, redirect, url_for, flash, jsonify, session
import os
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lower, desc, count, avg
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql.types import IntegerType, FloatType
import matplotlib
matplotlib.use('Agg')  # Use non-interactive backend for web applications
import matplotlib.pyplot as plt
import seaborn as sns
from io import BytesIO
import base64
import json

app = Flask(__name__)

@app.route('/api/spark_status')
def spark_status():
    try:
        spark = get_spark_session()
        return jsonify({
            'status': 'active',
            'app_name': spark.sparkContext.appName,
            'spark_version': spark.version
        })
    except:
        return jsonify({'status': 'inactive'})

@app.route('/api/rate_movie', methods=['POST'])
def api_rate_movie():
    """Handle like/skip/rating actions from frontend"""
    data = request.get_json()
    user_id = data.get('user_id')
    movie_name = data.get('movie_name')
    rating = data.get('rating')
    
    if not user_id or not movie_name or rating is None:
        return jsonify({'success': False, 'message': 'Missing required data'}), 400
    
    try:
        rating = int(rating)
        
        # Determine action based on rating
        if rating >= 4:
            action = 'like'
            message = "Thanks! We'll recommend more movies like this."
        elif rating <= 2:
            action = 'skip'
            message = "Got it! We'll avoid similar recommendations."
        else:
            action = 'neutral'
            message = "Rating saved! This helps improve our recommendations."
        
        # Save feedback
        save_user_feedback(user_id, movie_name, action)
        
        return jsonify({
            'success': True, 
            'message': message,
            'action': action
        })
        
    except Exception as e:
        print(f"❌ Error saving rating: {e}")
        return jsonify({'success': False, 'message': 'Error saving rating'}), 500

@app.route('/api/add_to_watchlist', methods=['POST'])
def api_add_to_watchlist():
    """Add movie to user's watchlist"""
    data = request.get_json()
    user_id = data.get('user_id')
    movie_name = data.get('movie_name')
    
    if not user_id or not movie_name:
        return jsonify({'success': False, 'message': 'Missing required data'}), 400
    
    try:
        # Check if movie is already in watchlist
        existing_watchlist = load_user_feedback(user_id, 'watchlist')
        if movie_name in existing_watchlist:
            return jsonify({
                'success': False, 
                'message': f'"{movie_name}" is already in your watchlist!'
            })
        
        save_user_feedback(user_id, movie_name, 'watchlist')
        return jsonify({
            'success': True, 
            'message': f'"{movie_name}" added to your watchlist!'
        })
        
    except Exception as e:
        print(f"❌ Error adding to watchlist: {e}")
        return jsonify({'success': False, 'message': 'Error adding to watchlist'}), 500

@app.route('/watchlist')
def watchlist():
    """Show user's watchlist page"""
    user_id = request.args.get('user_id')
    
    if not user_id:
        flash('Please login to view your watchlist.', 'warning')
        return redirect(url_for('returning_user'))
    
    try:
        # Get user's watchlist
        watchlist_movies = load_user_feedback(user_id, 'watchlist')
        
        if not watchlist_movies:
            return render_template('watchlist.html', 
                                 movies=[], 
                                 user_id=user_id,
                                 message="Your watchlist is empty. Start adding movies!")
        
        # Get full movie details from Spark
        spark = get_spark_session()
        movies_df = load_movies(spark)
        watchlist_df = movies_df.filter(col("Movie").isin(watchlist_movies))
        movies = watchlist_df.collect()
        
        print(f"📺 Showing {len(movies)} movies in watchlist for user {user_id}")
        
        return render_template('watchlist.html', 
                             movies=movies, 
                             user_id=user_id,
                             watchlist_count=len(movies))
        
    except Exception as e:
        print(f"❌ Error loading watchlist: {e}")
        flash('Error loading your watchlist. Please try again.', 'error')
        return redirect(url_for('index'))

@app.route('/api/remove_from_watchlist', methods=['POST'])
def api_remove_from_watchlist():
    """Remove movie from user's watchlist"""
    data = request.get_json()
    user_id = data.get('user_id')
    movie_name = data.get('movie_name')
    
    if not user_id or not movie_name:
        return jsonify({'success': False, 'message': 'Missing required data'}), 400
    
    try:
        import pandas as pd
        import os
        
        feedback_file = "user_feedback.csv"
        
        if os.path.exists(feedback_file):
            feedback_df = pd.read_csv(feedback_file)
            # Remove the watchlist entry
            feedback_df = feedback_df[~((feedback_df['user_id'] == user_id) & 
                                     (feedback_df['movie'] == movie_name) & 
                                     (feedback_df['action'] == 'watchlist'))]
            feedback_df.to_csv(feedback_file, index=False)
            
            print(f"🗑️ Removed {movie_name} from {user_id}'s watchlist")
            return jsonify({
                'success': True, 
                'message': f'"{movie_name}" removed from watchlist!'
            })
        else:
            return jsonify({'success': False, 'message': 'Watchlist not found'}), 404
            
    except Exception as e:
        print(f"❌ Error removing from watchlist: {e}")
        return jsonify({'success': False, 'message': 'Error removing from watchlist'}), 500

@app.route('/api/clear_watchlist', methods=['POST'])
def api_clear_watchlist():
    """Clear user's entire watchlist"""
    data = request.get_json()
    user_id = data.get('user_id')
    
    if not user_id:
        return jsonify({'success': False, 'message': 'Missing user ID'}), 400
    
    try:
        import pandas as pd
        import os
        
        feedback_file = "user_feedback.csv"
        
        if os.path.exists(feedback_file):
            feedback_df = pd.read_csv(feedback_file)
            # Remove all watchlist entries for this user
            removed_count = len(feedback_df[(feedback_df['user_id'] == user_id) & 
                                          (feedback_df['action'] == 'watchlist')])
            feedback_df = feedback_df[~((feedback_df['user_id'] == user_id) & 
                                     (feedback_df['action'] == 'watchlist'))]
            feedback_df.to_csv(feedback_file, index=False)
            
            print(f"🗑️ Cleared watchlist for {user_id} ({removed_count} movies)")
            return jsonify({
                'success': True, 
                'message': f'Watchlist cleared! Removed {removed_count} movies.'
            })
        else:
            return jsonify({'success': False, 'message': 'Watchlist not found'}), 404
            
    except Exception as e:
        print(f"❌ Error clearing watchlist: {e}")
        return jsonify({'success': False, 'message': 'Error clearing watchlist'}), 500

app.secret_key = 'cinematch_secret_key_2024'

# Initialize Spark Session
def get_spark_session():
    spark = SparkSession.builder \
        .appName("CINEMATCH_WebApp") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128MB") \
        .config("spark.logLevel", "WARN") \
        .getOrCreate()
    
    # Print Spark Web UI URL
    print(f"🚀 Spark Web UI available at: http://localhost:4040")
    print(f"📊 Spark Application ID: {spark.sparkContext.applicationId}")
    print(f"🔧 Spark Version: {spark.version}")
    
    return spark

# Load data functions
def load_movies(spark):
    return spark.read.csv("movies_full_dataset.csv", header=True, inferSchema=True)

def load_ratings(spark):
    return spark.read.csv("movies_user_ratings.csv", header=True, inferSchema=True)

def save_ratings(ratings_df):
    ratings_df.toPandas().to_csv("movies_user_ratings.csv", index=False)

# User feedback functions
def save_user_feedback(user_id, movie_name, action, rating=None):
    """Save user feedback (like/skip/watchlist/rating) to CSV using simple pandas approach"""
    import pandas as pd
    import os
    from datetime import datetime
    
    feedback_file = "user_feedback.csv"
    
    try:
        # Create new feedback entry
        new_feedback = {
            'user_id': user_id,
            'movie': movie_name,
            'action': action,  # 'like', 'skip', 'watchlist', 'rating'
            'rating': rating if rating is not None else '',
            'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        }
        
        # Load existing feedback or create new DataFrame
        if os.path.exists(feedback_file):
            try:
                feedback_df = pd.read_csv(feedback_file)
            except Exception:
                # If file is corrupted, create new one
                feedback_df = pd.DataFrame(columns=['user_id', 'movie', 'action', 'rating', 'timestamp'])
        else:
            feedback_df = pd.DataFrame(columns=['user_id', 'movie', 'action', 'rating', 'timestamp'])
        
        # Remove existing feedback for this user-movie combination if it exists
        if len(feedback_df) > 0:
            mask = ~((feedback_df['user_id'] == user_id) & 
                     (feedback_df['movie'] == movie_name) & 
                     (feedback_df['action'] == action))
            feedback_df = feedback_df[mask]
        
        # Add new feedback
        new_row_df = pd.DataFrame([new_feedback])
        if len(feedback_df) > 0:
            feedback_df = pd.concat([feedback_df, new_row_df], ignore_index=True)
        else:
            feedback_df = new_row_df
        
        # Save back to CSV safely
        feedback_df.to_csv(feedback_file, index=False)
        print(f"💾 Saved {action} for user {user_id}: {movie_name}")
        
    except Exception as e:
        print(f"❌ Error saving user feedback: {e}")
        # Fallback: append to file directly
        try:
            with open(feedback_file, 'a') as f:
                if os.path.getsize(feedback_file) == 0:
                    f.write('user_id,movie,action,rating,timestamp\n')
                f.write(f"{user_id},{movie_name},{action},{rating or ''},{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n")
            print(f"💾 Fallback save successful for {action}")
        except Exception as fe:
            print(f"❌ Fallback save failed: {fe}")

def load_user_feedback(user_id, action=None):
    """Load user feedback from CSV"""
    import pandas as pd
    import os
    
    feedback_file = "user_feedback.csv"
    
    if not os.path.exists(feedback_file):
        return []
    
    try:
        feedback_df = pd.read_csv(feedback_file)
        user_feedback = feedback_df[feedback_df['user_id'] == user_id]
        
        if action:
            user_feedback = user_feedback[user_feedback['action'] == action]
        
        return user_feedback['movie'].tolist()
    except Exception as e:
        print(f"❌ Error loading user feedback: {e}")
        return []

def get_personalized_recommendations(spark, user_id, strategy='top_rated', limit=10):
    """Get recommendations considering user's likes and skips"""
    movies_df = load_movies(spark)
    
    # Get user's feedback
    liked_movies = load_user_feedback(user_id, 'like')
    skipped_movies = load_user_feedback(user_id, 'skip')
    watchlisted_movies = load_user_feedback(user_id, 'watchlist')
    
    print(f"🎯 User {user_id} has liked {len(liked_movies)} movies, skipped {len(skipped_movies)} movies, watchlisted {len(watchlisted_movies)} movies")
    
    # Exclude skipped movies and watchlisted movies (to avoid duplicates)
    exclude_movies = skipped_movies + watchlisted_movies
    if exclude_movies:
        movies_df = movies_df.filter(~col("Movie").isin(exclude_movies))
        print(f"🚫 Excluding {len(exclude_movies)} movies (skipped + watchlisted)")
    
    # If user has liked movies, try to recommend similar ones
    if liked_movies and strategy != 'hidden_gems':  # Don't restrict for hidden gems
        print(f"❤️ Finding movies similar to liked ones: {liked_movies[:3]}...")
        # Get genres of liked movies
        liked_df = load_movies(spark).filter(col("Movie").isin(liked_movies))  # Use fresh movies data
        if liked_df.count() > 0:
            # Collect genres from liked movies
            liked_genres = []
            for row in liked_df.select("Genre").collect():
                if row.Genre:
                    liked_genres.extend([g.strip() for g in row.Genre.split(',')])
            
            # Find most common genres
            if liked_genres:
                from collections import Counter
                common_genres = Counter(liked_genres).most_common(3)
                print(f"🎭 Preferred genres: {[g[0] for g in common_genres]}")
                
                # Create a preference-based boost but don't strictly filter
                # This allows for variety while considering preferences
                preferred_genre_names = [g[0] for g in common_genres]
                
                # For non-genre_mix strategies, give preference to liked genres
                if strategy not in ['genre_mix', 'hidden_gems']:
                    genre_filter = None
                    for genre in preferred_genre_names:
                        condition = lower(col("Genre")).contains(genre.lower())
                        genre_filter = condition if genre_filter is None else genre_filter | condition
                    
                    if genre_filter is not None:
                        preferred_movies = movies_df.filter(genre_filter)
                        if preferred_movies.count() >= limit // 2:  # If we have enough preferred movies
                            movies_df = preferred_movies
                            print(f"🎯 Focusing on preferred genres for recommendations")
    
    # Apply strategy-based filtering with less restrictive conditions
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, lit, rand
    
    if strategy == 'recent_hits':
        movies_df = movies_df.filter(col("Year") >= 2010).filter(col("Rating") >= 7.0)  # More inclusive
        movie_window = Window.partitionBy(lit(1)).orderBy(desc("Rating"), desc("Year"))
        strategy_message = "Recent blockbusters and acclaimed films"
    elif strategy == 'genre_mix':
        movies_df = movies_df.filter(col("Rating") >= 7.5)  # More inclusive
        movie_window = Window.partitionBy(lit(1)).orderBy(rand())
        strategy_message = "Diverse mix of highly-rated films across genres"
    elif strategy == 'hidden_gems':
        movies_df = movies_df.filter((col("Rating") >= 7.0) & (col("Rating") <= 8.5))  # More inclusive
        movie_window = Window.partitionBy(lit(1)).orderBy(rand())
        strategy_message = "Hidden gems you might have missed"
    else:  # top_rated
        movies_df = movies_df.filter(col("Rating") >= 7.0)  # Ensure quality
        movie_window = Window.partitionBy(lit(1)).orderBy(desc("Rating"), desc("Year"))
        strategy_message = "Top-rated movies of all time"
    
    movies_with_id = movies_df.withColumn("movie_id", row_number().over(movie_window))
    
    if strategy in ['genre_mix', 'hidden_gems']:
        recommendations = movies_with_id.orderBy(rand()).limit(limit).collect()
    else:
        recommendations = movies_with_id.orderBy(desc("Rating"), desc("Year")).limit(limit).collect()
    
    print(f"✅ Generated {len(recommendations)} recommendations using {strategy} strategy")
    
    # If we don't have enough recommendations, fall back to top-rated without restrictions
    if len(recommendations) < 3:
        print("⚠️ Not enough recommendations, falling back to unrestricted top-rated movies...")
        movies_df = load_movies(spark)
        if exclude_movies:
            movies_df = movies_df.filter(~col("Movie").isin(exclude_movies))
        
        movie_window = Window.partitionBy(lit(1)).orderBy(desc("Rating"), desc("Year"))
        movies_with_id = movies_df.withColumn("movie_id", row_number().over(movie_window))
        recommendations = movies_with_id.orderBy(desc("Rating"), desc("Year")).limit(limit).collect()
        strategy_message = "Top-rated movies (expanded selection)"
    
    return recommendations, strategy_message

# Content-Based Filtering for new users
def get_cbf_recommendations(spark, genres, languages, exclude_movies=None, limit=10):
    movies_df = load_movies(spark)
    
    # Create genre and language conditions
    genre_conditions = [lower(col("Genre")).contains(genre.lower().strip()) for genre in genres]
    lang_conditions = [lower(col("Language")).contains(lang.lower().strip()) for lang in languages]
    
    # Combine conditions
    genre_filter = genre_conditions[0]
    for condition in genre_conditions[1:]:
        genre_filter = genre_filter | condition
    
    lang_filter = lang_conditions[0]
    for condition in lang_conditions[1:]:
        lang_filter = lang_filter | condition
    
    # Filter movies
    filtered_movies = movies_df.filter(genre_filter & lang_filter)
    
    # Exclude already rated movies if provided
    if exclude_movies:
        filtered_movies = filtered_movies.filter(~col("Movie").isin(exclude_movies))
    
    # Add row_number as movie_id with proper partitioning to avoid warnings
    from pyspark.sql.window import Window
    from pyspark.sql.functions import row_number, lit
    
    # Use a partitioned window to avoid warning
    window = Window.partitionBy(lit(1)).orderBy(desc("Rating"), desc("Year"))
    filtered_movies_with_id = filtered_movies.withColumn("movie_id", row_number().over(window))
    
    # Get top movies sorted by rating and year
    recommendations = filtered_movies_with_id.orderBy(desc("Rating"), desc("Year")).limit(limit)
    
    return recommendations.collect()

# ALS Collaborative Filtering for returning users
def get_als_recommendations(spark, user_id, limit=10):
    try:
        movies_df = load_movies(spark)
        
        if movies_df.count() == 0:
            print("No movies data available")
            return []
        
        # Add movie_id based on movie name with proper partitioning
        from pyspark.sql.window import Window
        from pyspark.sql.functions import row_number, lit
        
        # Create a movie mapping with IDs using partitioned window
        movie_window = Window.partitionBy(lit(1)).orderBy("Movie")
        movies_with_id = movies_df.withColumn("movie_id", row_number().over(movie_window))
        
        # For simplified version, return top-rated movies
        # In a full implementation, you would implement proper ALS here
        recommendations = movies_with_id.orderBy(desc("Rating"), desc("Year")).limit(limit)
        
        return recommendations.collect()
        
    except Exception as e:
        print(f"ALS Error: {e}")
        # Fallback to popular movies
        try:
            movies_df = load_movies(spark)
            from pyspark.sql.window import Window
            from pyspark.sql.functions import row_number, lit
            movie_window = Window.partitionBy(lit(1)).orderBy(desc("Rating"))
            movies_with_id = movies_df.withColumn("movie_id", row_number().over(movie_window))
            return movies_with_id.limit(limit).collect()
        except Exception as fallback_error:
            print(f"Fallback error: {fallback_error}")
            return []

# Generate charts
def create_rating_chart(movies_data, chart_type="bar"):
    if not movies_data:
        return None
    
    try:
        # Set matplotlib to use Agg backend explicitly
        plt.switch_backend('Agg')
        
        # Create figure with explicit DPI and size
        fig = plt.figure(figsize=(12, 6), dpi=100)
        ax = fig.add_subplot(111)
        
        titles = [movie.Movie[:20] + "..." if len(movie.Movie) > 20 else movie.Movie for movie in movies_data]
        ratings = [float(movie.Rating) for movie in movies_data]
        
        if chart_type == "bar":
            bars = ax.bar(range(len(titles)), ratings, color='#FF6B6B', alpha=0.8)
            ax.set_xticks(range(len(titles)))
            ax.set_xticklabels(titles, rotation=45, ha='right')
        else:
            ax.plot(range(len(titles)), ratings, marker='o', linewidth=2, markersize=8, color='#4ECDC4')
            ax.set_xticks(range(len(titles)))
            ax.set_xticklabels(titles, rotation=45, ha='right')
        
        ax.set_ylabel('Rating')
        ax.set_title('Movie Ratings Overview')
        ax.grid(True, alpha=0.3)
        plt.tight_layout()
        
        # Convert to base64 string
        buffer = BytesIO()
        fig.savefig(buffer, format='png', dpi=100, bbox_inches='tight', facecolor='white')
        buffer.seek(0)
        plot_data = buffer.getvalue()
        buffer.close()
        
        # Clean up matplotlib resources
        plt.close(fig)
        plt.close('all')
        
        return base64.b64encode(plot_data).decode()
        
    except Exception as e:
        print(f"Chart generation error: {e}")
        # Clean up on error
        plt.close('all')
        return None

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/new_user')
def new_user():
    return render_template('new_user.html')

@app.route('/register', methods=['POST'])
def register():
    user_id = request.form.get('user_id')
    genres = request.form.get('genres').split(',')
    languages = request.form.get('languages').split(',')
    
    if not user_id or not genres or not languages:
        flash('Please fill all fields', 'error')
        return redirect(url_for('new_user'))
    
    # Store in session for later use
    session_data = {
        'user_id': user_id,
        'genres': genres,
        'languages': languages
    }
    
    # Get initial movie recommendations
    spark = get_spark_session()
    movies = get_cbf_recommendations(spark, genres, languages, limit=10)
    
    return render_template('rate_movies.html', movies=movies, user_data=session_data)

@app.route('/rate_movies', methods=['POST'])
def rate_movies():
    user_id = request.form.get('user_id')
    genres = request.form.get('genres', '').split(',') if request.form.get('genres') else ['Action']
    languages = request.form.get('languages', '').split(',') if request.form.get('languages') else ['English']
    
    # Get the original movies to map indices to movie names
    spark = get_spark_session()
    movies = get_cbf_recommendations(spark, genres, languages, limit=10)
    
    ratings_data = []
    
    # Extract ratings from form using indices
    for key, value in request.form.items():
        if key.startswith('rating_') and value:
            try:
                movie_index = int(key.replace('rating_', ''))
                if movie_index < len(movies):
                    movie = movies[movie_index]
                    ratings_data.append({
                        'user_id': user_id,
                        'movie_name': movie.Movie,
                        'rating': float(value)
                    })
                    print(f"Rated: {movie.Movie} - {value} stars")
            except (ValueError, IndexError) as e:
                print(f"Error processing rating {key}: {e}")
    
    if ratings_data:
        # Save ratings to user feedback system
        for rating in ratings_data:
            try:
                save_user_feedback(rating['user_id'], rating['movie_name'], 'rating', rating['rating'])
            except Exception as e:
                print(f"Error saving rating: {e}")
        
        flash(f'Successfully rated {len(ratings_data)} movies!', 'success')
        
        try:
            # Get new recommendations excluding rated movies
            rated_movies = [r['movie_name'] for r in ratings_data]
            recommendations = get_cbf_recommendations(spark, genres, languages, exclude_movies=rated_movies)
            chart_data = create_rating_chart(recommendations) if recommendations else None
            
            return render_template('recommendations.html', 
                                 movies=recommendations, 
                                 chart=chart_data,
                                 user_id=user_id)
        except Exception as e:
            print(f"Error getting recommendations: {e}")
            flash('Error generating recommendations. Please try again.', 'error')
            return redirect(url_for('new_user'))
    else:
        flash('Please rate at least one movie before submitting.', 'warning')
        return render_template('rate_movies.html', movies=movies, user_data={'user_id': user_id, 'genres': genres, 'languages': languages})

@app.route('/returning_user')
def returning_user():
    return render_template('returning_user.html')

@app.route('/refresh_recommendations', methods=['GET', 'POST'])
def refresh_recommendations():
    # Get user_id from either POST data or query parameter
    user_id = request.form.get('user_id') or request.args.get('user_id')
    
    print(f"🔄 Refresh request for user: {user_id}")
    
    if not user_id:
        flash('Session expired. Please login again.', 'warning')
        return redirect(url_for('returning_user'))
    
    try:
        print("🔧 Initializing Spark session for refresh...")
        spark = get_spark_session()
        
        print("📂 Loading movies dataset for refresh...")
        movies_df = load_movies(spark)
        
        movie_count = movies_df.count()
        print(f"📊 Loaded {movie_count} movies from dataset")
        
        if movie_count == 0:
            print("❌ No movie data available")
            flash('No movie data available. Please try again later.', 'error')
            return redirect(url_for('returning_user'))
        
        print("🎬 Generating fresh recommendations for returning user...")
        # Determine recommendation strategy based on refresh count (simulate variety)
        import random
        strategy = random.choice(['top_rated', 'recent_hits', 'genre_mix', 'hidden_gems'])
        print(f"🎲 Using recommendation strategy: {strategy}")
        
        # Get personalized recommendations considering user feedback
        recommendations, strategy_message = get_personalized_recommendations(
            spark, user_id, strategy, limit=10
        )
        
        # If not enough movies from strategy, fall back to top-rated
        if len(recommendations) < 5:
            print("🔄 Strategy didn't yield enough movies, falling back to top-rated...")
            recommendations, strategy_message = get_personalized_recommendations(
                spark, user_id, 'top_rated', limit=10
            )
        
        print(f"✅ Generated {len(recommendations)} fresh recommendations")
        
        if not recommendations:
            print("⚠️ No recommendations could be generated")
            flash('No recommendations available. Please try again later.', 'warning')
            return redirect(url_for('returning_user'))
        
        # Generate chart
        print("📈 Creating fresh visualization chart...")
        chart_data = create_rating_chart(recommendations) if recommendations else None
        
        if chart_data:
            print("✅ Fresh chart generated successfully")
        else:
            print("⚠️ Chart generation failed")
        
        flash(f'Fresh recommendations generated: {strategy_message}', 'success')
        
        print(f"🎉 Successfully refreshed recommendations for user: {user_id}")
        return render_template('recommendations.html', 
                             movies=recommendations, 
                             chart=chart_data,
                             user_id=user_id,
                             returning_user=True)
        
    except Exception as e:
        print(f"❌ Refresh error for user {user_id}: {str(e)}")
        print(f"❌ Error type: {type(e).__name__}")
        import traceback
        print(f"❌ Full traceback: {traceback.format_exc()}")
        flash('Error refreshing recommendations. Please try again.', 'error')
        return redirect(url_for('returning_user'))

@app.route('/rate_more_movies')
def rate_more_movies():
    user_id = request.args.get('user_id')
    
    if not user_id:
        flash('Session expired. Please login again.', 'warning')
        return redirect(url_for('returning_user'))
    
    try:
        print(f"🎬 Getting more movies to rate for user: {user_id}")
        spark = get_spark_session()
        movies_df = load_movies(spark)
        
        # Get a random selection of good movies for rating
        from pyspark.sql.functions import rand
        movies_to_rate = movies_df.filter(col("Rating") >= 7.0) \
                                 .orderBy(rand()) \
                                 .limit(15).collect()
        
        if not movies_to_rate:
            flash('No movies available for rating at the moment.', 'warning')
            return redirect(url_for('refresh_recommendations', user_id=user_id))
        
        # Create session data for returning user
        session_data = {
            'user_id': user_id,
            'returning_user': True
        }
        
        print(f"✅ Found {len(movies_to_rate)} movies for rating")
        return render_template('rate_movies.html', 
                             movies=movies_to_rate, 
                             user_data=session_data,
                             returning_user=True)
        
    except Exception as e:
        print(f"❌ Error getting movies to rate: {e}")
        flash('Error loading movies for rating. Please try again.', 'error')
        return redirect(url_for('refresh_recommendations', user_id=user_id))

@app.route('/login', methods=['POST'])
def login():
    user_id = request.form.get('user_id')
    print(f"🔐 Login attempt for user: {user_id}")
    
    if not user_id:
        flash('Please enter your User ID', 'error')
        return redirect(url_for('returning_user'))
    
    try:
        print("🔧 Initializing Spark session...")
        spark = get_spark_session()
        
        print("📂 Loading movies dataset...")
        movies_df = load_movies(spark)
        
        movie_count = movies_df.count()
        print(f"📊 Loaded {movie_count} movies from dataset")
        
        if movie_count == 0:
            print("❌ No movie data available")
            flash('No movie data available. Please check the dataset.', 'error')
            return redirect(url_for('returning_user'))
        
        print("🎬 Generating recommendations for returning user...")
        # Get popular movie recommendations for returning users
        from pyspark.sql.window import Window
        from pyspark.sql.functions import row_number, lit
        
        # Create window for ranking movies by rating
        movie_window = Window.partitionBy(lit(1)).orderBy(desc("Rating"), desc("Year"))
        movies_with_id = movies_df.withColumn("movie_id", row_number().over(movie_window))
        
        # Get top 10 recommendations
        recommendations = movies_with_id.orderBy(desc("Rating"), desc("Year")).limit(10).collect()
        print(f"✅ Generated {len(recommendations)} recommendations")
        
        if not recommendations:
            print("⚠️ No recommendations could be generated")
            flash('No recommendations available. Please try again later.', 'warning')
            return redirect(url_for('returning_user'))
        
        # Generate chart
        print("📈 Creating visualization chart...")
        chart_data = create_rating_chart(recommendations) if recommendations else None
        
        if chart_data:
            print("✅ Chart generated successfully")
        else:
            print("⚠️ Chart generation failed")
        
        flash(f'Welcome back! Here are your personalized recommendations.', 'success')
        
        print(f"🎉 Successfully processed login for user: {user_id}")
        return render_template('recommendations.html', 
                             movies=recommendations, 
                             chart=chart_data,
                             user_id=user_id,
                             returning_user=True)
        
    except Exception as e:
        print(f"❌ Login error for user {user_id}: {str(e)}")
        print(f"❌ Error type: {type(e).__name__}")
        import traceback
        print(f"❌ Full traceback: {traceback.format_exc()}")
        flash('Error generating recommendations. Please try again later.', 'error')
        return redirect(url_for('returning_user'))

if __name__ == '__main__':
    print("🎬 CINEMATCH Movie Recommendation System")
    print("=" * 50)
    print("🌐 Flask Web App: http://localhost:5000")
    print("🚀 Spark Web UI: http://localhost:4040")
    print("📊 Access Spark UI after first recommendation request")
    print("=" * 50)
    app.run(debug=True, port=5000)
